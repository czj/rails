import consumerTest from "../test_helpers/consumer_test_helper"
import * as ActionCable from "../../../../app/javascript/action_cable/index"

const {module} = QUnit

// These tests ensure the client prevents race conditions in subscription management caused by the fact that the server process commands concurrently.
// We use the same scenario: rapid subscribe-unsubscribe-subscribe command sequence. Depending on the order of server-side completeness and confirmation message delivery, various state corruptions might occur.
module("ActionCable.Subscriptions race conditions", (hooks) => {
  const originalCooldownInterval = ActionCable.Subscriptions.subscribeCooldownInterval
  hooks.beforeEach(() => ActionCable.Subscriptions.subscribeCooldownInterval = 60)
  hooks.afterEach(() => ActionCable.Subscriptions.subscribeCooldownInterval = originalCooldownInterval)

  // Fast subscribe, slow unsubscribe: the unsubscribe is the last command to complete server-side.
  //
  // Here is the race condition we had previously and want to protect against with this test:
  // - The first subscribe confirms with a short delay; the confirmation is applied to the the second subsription by identifier, so the client believes it is connected.
  // - However, the second subscribe is a no-op (already subscribed server-side).
  // - Then the unsubscribe finally completes and removes the subscription from the server.
  // - The client now holds a "ghost" subscription: connected, but unknown to the server.
  consumerTest("slow unsubscribe should not affect re-subscribe", ({ consumer, server, assert, done }) => {
    let serverSubscriptions = {}

    server.on("message", (message) => {
      const data = JSON.parse(message)
      if (data.command === "subscribe") {
        if (serverSubscriptions[data.identifier]) return

        serverSubscriptions[data.identifier] = true
        setTimeout(() => {
          server.send(JSON.stringify({ identifier: data.identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 20)
      } else if (data.command === "unsubscribe") {
        if (!serverSubscriptions[data.identifier]) return

        // Emulate slow unsubscribed callback
        setTimeout(() => {
          delete serverSubscriptions[data.identifier]
        }, 50)
      }
    })

    let connectedCalled = false

    const first = consumer.subscriptions.create("notifications")
    first.unsubscribe()
    const second = consumer.subscriptions.create("notifications", {
      connected() { connectedCalled = true }
    })

    setTimeout(() => {
      assert.ok(connectedCalled, "client received a confirmation and believes it is subscribed")
      assert.ok(serverSubscriptions[second.identifier], "server agrees the channel is subscribed")
      assert.equal(consumer.subscriptions.guarantor.pendingSubscriptions.length, 0, "no pending subscriptions")
      done()
    }, 100)
  })

  // Slower subscribe, fast unsubscribe: the unsubscribe completes before the first subscribe and no-op, the confirmation arrives in-between unsubscribe and the second subscribe.
  //
  // Reported in https://github.com/rails/rails/issues/44652.
  //
  // Here is the race condition we had previously and want to protect against with this test:
  // - The unsubscribe completes quickly and does nothing (there is no subscription registered yet).
  // - The first subscribe confirms with a delay; the confirmation lands in the gap between the unsubscribe and the re-subscribe, when no subscription is registered for the identifier, so it is ignored by the client.
  // - The second subscribe is a no-op (already subscribed server-side), so its confirmation never comes and the client never fires connected.
  // - The client is stuck pending: the server has the channel subscribed, but the client believes it is not connected.
  consumerTest("fast unsubscribe should not swallow re-subscribe confirmation", ({ consumer, server, assert, done }) => {
    let serverSubscriptions = {}

    server.on("message", (message) => {
      const data = JSON.parse(message)
      if (data.command === "subscribe") {
        // Emulate slow subscribed callback
        setTimeout(() => {
          if (serverSubscriptions[data.identifier]) return

          serverSubscriptions[data.identifier] = true
          server.send(JSON.stringify({ identifier: data.identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 30)
      } else if (data.command === "unsubscribe") {
        // Fast unsubscribed callback
        setTimeout(() => {
          delete serverSubscriptions[data.identifier]
        }, 5)
      }
    })

    let connectedCalled = false

    const first = consumer.subscriptions.create("slow_notifications")
    first.unsubscribe()

    // Re-subscribe only after the stale confirmation (~30ms) has come and gone, so it lands in the gap and is ignored.
    setTimeout(() => {
      const second = consumer.subscriptions.create("slow_notifications", {
        connected() { connectedCalled = true }
      })

      setTimeout(() => {
        assert.ok(connectedCalled, "client received a confirmation and believes it is subscribed")
        assert.ok(serverSubscriptions[second.identifier], "server agrees the channel is subscribed")
        assert.equal(consumer.subscriptions.guarantor.pendingSubscriptions.length, 0, "no pending subscriptions")
        done()
      }, 150)
    }, 50)
  })

  // A second subscription to an identifier that is already confirmed, e.g. two identical
  // <turbo-cable-stream-source> elements on a page (hotwired/turbo-rails#777).
  //
  // The server confirms an identifier once and ignores a duplicate subscribe (or raises
  // AlreadySubscribedError since #50979), so the second subscription never received a
  // confirmation and the guarantor kept resending subscribe every 500ms.
  consumerTest("subscribing again to a confirmed identifier should connect without another subscribe", ({ consumer, server, assert, done }) => {
    let serverSubscriptions = {}
    let subscribeCommands = 0

    server.on("message", (message) => {
      const data = JSON.parse(message)
      if (data.command === "subscribe") {
        subscribeCommands++
        if (serverSubscriptions[data.identifier]) return

        serverSubscriptions[data.identifier] = true
        setTimeout(() => {
          server.send(JSON.stringify({ identifier: data.identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 5)
      }
    })

    let firstConnectedCount = 0
    let secondConnectedCount = 0

    consumer.subscriptions.create("shared_notifications", {
      connected() { firstConnectedCount++ }
    })

    setTimeout(() => {
      const second = consumer.subscriptions.create("shared_notifications", {
        connected() { secondConnectedCount++ }
      })

      setTimeout(() => {
        assert.equal(secondConnectedCount, 1, "second subscription is connected once")
        assert.equal(firstConnectedCount, 1, "first subscription is not connected again")
        assert.ok(serverSubscriptions[second.identifier], "server agrees the channel is subscribed")
        assert.equal(subscribeCommands, 1, "no duplicate subscribe is sent")
        assert.equal(consumer.subscriptions.guarantor.pendingSubscriptions.length, 0, "no pending subscriptions")
        done()
      }, 50)
    }, 30)
  })

  // A confirmation belongs to the WebSocket connection it came on: once that connection is
  // closed, a new subscription must not be reported as connected until the server confirms it again.
  consumerTest("a confirmation should not be reused after the connection closes", ({ consumer, server, assert, done }) => {
    server.on("message", (message) => {
      const data = JSON.parse(message)
      if (data.command === "subscribe") {
        setTimeout(() => {
          server.send(JSON.stringify({ identifier: data.identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 5)
      }
    })

    let firstConnected = false
    let secondConnected = false

    consumer.subscriptions.create("closing_notifications", {
      connected() { firstConnected = true }
    })

    setTimeout(() => {
      assert.ok(firstConnected, "first subscription is confirmed before the connection closes")
      consumer.connection.monitor.stop()
      server.close()

      setTimeout(() => {
        consumer.subscriptions.create("closing_notifications", {
          connected() { secondConnected = true }
        })

        setTimeout(() => {
          assert.notOk(secondConnected, "second subscription is not connected on a closed connection")
          done()
        }, 30)
      }, 20)
    }, 20)
  })

  // Connection#open() uninstalls the handlers of a socket that is still closing, so that socket's
  // close event is never handled: its confirmations must not be reused on the new socket.
  consumerTest("a confirmation should not be reused on a socket replacing one still closing", {connect: false}, ({ consumer, server, assert, done }) => {
    let connections = 0
    let subscribeCommands = 0
    let secondConnected = false

    server.on("message", (message) => {
      const data = JSON.parse(message)
      if (data.command === "subscribe") {
        subscribeCommands++
        // Only the first socket confirms.
        if (connections > 1) return
        setTimeout(() => {
          server.send(JSON.stringify({ identifier: data.identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 5)
      }
    })

    server.on("connection", () => {
      connections++
      if (connections === 1) {
        consumer.subscriptions.create("replaced_notifications", {
          connected() {
            const oldSocket = consumer.connection.webSocket
            oldSocket.listeners = {}
            oldSocket.close()
            oldSocket.readyState = WebSocket.CLOSING
            consumer.connection.open()
          }
        })
      } else {
        consumer.subscriptions.create("replaced_notifications", {
          connected() { secondConnected = true }
        })

        setTimeout(() => {
          assert.notOk(secondConnected, "second subscription waits for the new socket to confirm it")
          assert.equal(subscribeCommands, 2, "second subscription is sent on the new socket")
          done()
        }, 30)
      }
    })

    consumer.connect()
  })

  // A subscribe postponed after an unsubscribe runs for every subscription to the identifier when
  // the cooldown ends, including one that was confirmed in the meantime: it must not connect again.
  consumerTest("a postponed subscribe should not connect an already connected subscription again", ({ consumer, server, assert, done }) => {
    let serverSubscriptions = {}

    server.on("message", (message) => {
      const data = JSON.parse(message)
      if (data.command === "subscribe") {
        if (serverSubscriptions[data.identifier]) return

        serverSubscriptions[data.identifier] = true
        setTimeout(() => {
          server.send(JSON.stringify({ identifier: data.identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 5)
      } else if (data.command === "unsubscribe") {
        delete serverSubscriptions[data.identifier]
      }
    })

    let postponedConnectedCount = 0
    let laterConnectedCount = 0

    // Cooldown is 60ms: the unsubscribe at 20ms holds subscribes back until 80ms.
    const first = consumer.subscriptions.create("postponed_notifications")

    setTimeout(() => first.unsubscribe(), 20)

    // Postponed until 50 + 60 = 110ms.
    setTimeout(() => {
      consumer.subscriptions.create("postponed_notifications", {
        connected() { postponedConnectedCount++ }
      })
    }, 50)

    // After the cooldown, before the postponed subscribe: sent and confirmed right away.
    setTimeout(() => {
      consumer.subscriptions.create("postponed_notifications", {
        connected() { laterConnectedCount++ }
      })
    }, 90)

    setTimeout(() => {
      assert.equal(laterConnectedCount, 1, "subscription confirmed before the postponed subscribe is connected once")
      assert.equal(postponedConnectedCount, 1, "postponed subscription is connected once")
      assert.equal(consumer.subscriptions.guarantor.pendingSubscriptions.length, 0, "no pending subscriptions")
      done()
    }, 160)
  })
})
