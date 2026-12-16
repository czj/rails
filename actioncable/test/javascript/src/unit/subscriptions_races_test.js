import consumerTest from "../test_helpers/consumer_test_helper"
import * as ActionCable from "../../../../app/javascript/action_cable/index"

const {module} = QUnit

// These tests ensure the client prevents race conditions in subscription management caused by the fact that the server process commands concurrently.
// The first two tests use the same scenario: rapid subscribe-unsubscribe-subscribe command sequence. Depending on the order of server-side completeness and confirmation message delivery, various state corruptions might occur.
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
      const { command, identifier } = JSON.parse(message)
      if (command === "subscribe") {
        if (serverSubscriptions[identifier]) return

        serverSubscriptions[identifier] = true
        setTimeout(() => {
          server.send(JSON.stringify({ identifier: identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 20)
      } else if (command === "unsubscribe") {
        if (!serverSubscriptions[identifier]) return

        // Emulate slow unsubscribed callback
        setTimeout(() => {
          delete serverSubscriptions[identifier]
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
      assert.equal(consumer.subscriptions.guarantor.pendingIdentifiers.size, 0, "no pending identifiers")
      done()
    }, 200)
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
      const { command, identifier } = JSON.parse(message)
      if (command === "subscribe") {
        // Emulate slow subscribed callback
        setTimeout(() => {
          if (serverSubscriptions[identifier]) return

          serverSubscriptions[identifier] = true
          server.send(JSON.stringify({ identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 30)
      } else if (command === "unsubscribe") {
        // Fast unsubscribed callback
        setTimeout(() => {
          delete serverSubscriptions[identifier]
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
        assert.equal(consumer.subscriptions.guarantor.pendingIdentifiers.size, 0, "no pending identifiers")
        done()
      }, 150)
    }, 50)
  })

  // The server confirms each identifier only once (hotwired/turbo-rails#777).
  consumerTest("a second subscription to a confirmed identifier connects without resubscribing", ({ consumer, server, assert, done }) => {
    let subscribeCount = 0
    let secondConnection

    server.on("message", (message) => {
      const { command, identifier } = JSON.parse(message)
      if (command !== "subscribe") return

      subscribeCount++
      if (subscribeCount === 1) {
        setTimeout(() => {
          server.send(JSON.stringify({ identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 0)
      }
    })

    consumer.subscriptions.create("notifications", {
      connected() {
        consumer.subscriptions.create("notifications", {
          connected(info) { secondConnection = info }
        })

        setTimeout(() => {
          assert.deepEqual(secondConnection, { reconnected: false }, "the second subscription connected locally")
          assert.equal(subscribeCount, 1, "the client sent only one subscribe command")
          assert.equal(consumer.subscriptions.guarantor.pendingIdentifiers.size, 0, "no pending identifiers")
          done()
        }, 50)
      }
    })
  })

  consumerTest("reload sends a fresh subscribe for a shared identifier", ({ consumer, server, assert, done }) => {
    let subscribeCount = 0
    let connectedCount = 0
    const callbacks = { connected() { connectedCount++ } }

    server.on("message", (message) => {
      if (JSON.parse(message).command === "subscribe") subscribeCount++
    })

    const first = consumer.subscriptions.create("notifications", callbacks)
    consumer.subscriptions.create("notifications", callbacks)
    server.broadcastTo(first, { message_type: "confirmation" }, () => {
      assert.equal(connectedCount, 2)
      consumer.subscriptions.reset()
      consumer.subscriptions.reload()

      setTimeout(() => {
        assert.equal(subscribeCount, 2, "one subscribe per connection")
        assert.equal(connectedCount, 2, "both subscriptions wait for a new confirmation")
        server.broadcastTo(first, { message_type: "confirmation" }, () => {
          assert.equal(connectedCount, 4, "both subscriptions connected again")
          done()
        })
      }, 20)
    })
  })

  // Same-tick unsubscribe and re-create, e.g. a Turbo navigation between two pages streaming from the same record,
  // with the unsubscribe completing before the first subscribe server-side (as in the test above).
  consumerTest("re-subscribing in the same tick as the unsubscribe should connect", ({ consumer, server, assert, done }) => {
    let serverSubscriptions = {}
    let subscribeCommands = 0

    server.on("message", (message) => {
      const { command, identifier } = JSON.parse(message)
      if (command === "subscribe") {
        subscribeCommands++
        // Emulate slow subscribed callback
        setTimeout(() => {
          if (serverSubscriptions[identifier]) return

          serverSubscriptions[identifier] = true
          server.send(JSON.stringify({ identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 30)
      } else if (command === "unsubscribe") {
        // Fast unsubscribed callback
        setTimeout(() => {
          delete serverSubscriptions[identifier]
        }, 5)
      }
    })

    let connectedCalled = false
    const first = consumer.subscriptions.create("same_tick_notifications")
    first.unsubscribe()
    const second = consumer.subscriptions.create("same_tick_notifications", {
      connected() { connectedCalled = true }
    })

    setTimeout(() => {
      assert.ok(connectedCalled, "client received a confirmation and believes it is subscribed")
      assert.ok(serverSubscriptions[second.identifier], "server agrees the channel is subscribed")
      assert.equal(consumer.subscriptions.guarantor.pendingIdentifiers.size, 0, "no pending identifiers")
      done()
    }, 400)
  })

  // A rejected callback that subscribes again, while another subscription to the same identifier is still being rejected.
  consumerTest("subscribing again from a rejected callback should send a new subscribe", ({ consumer, server, assert, done }) => {
    let subscribeCommands = 0

    server.on("message", (message) => {
      const { command, identifier } = JSON.parse(message)
      if (command !== "subscribe") return

      subscribeCommands++
      const type = subscribeCommands === 1 ? "rejection" : "confirmation"
      setTimeout(() => {
        server.send(JSON.stringify({ identifier, type: ActionCable.INTERNAL.message_types[type] }))
      }, 5)
    })

    let retryConnected = false
    let retried = false
    const mixin = {
      rejected() {
        if (retried) return
        retried = true
        consumer.subscriptions.create("rejected_notifications", {
          connected() { retryConnected = true }
        })
      }
    }

    consumer.subscriptions.create("rejected_notifications", mixin)
    consumer.subscriptions.create("rejected_notifications", mixin)

    setTimeout(() => {
      assert.ok(retryConnected, "the retry is connected")
      done()
    }, 100)
  })

  // A subscription performing an action right after being created, within the cooldown of an unsubscribe.
  consumerTest("a message from a re-created subscription should reach the server after its subscribe", ({ consumer, server, assert, done }) => {
    const commands = []

    server.on("message", (message) => {
      const { command, identifier } = JSON.parse(message)
      commands.push(command)
      if (command === "subscribe") {
        setTimeout(() => {
          server.send(JSON.stringify({ identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 5)
      }
    })

    const first = consumer.subscriptions.create("performing_notifications")
    setTimeout(() => {
      first.unsubscribe()
      const second = consumer.subscriptions.create("performing_notifications")
      second.perform("join")

      setTimeout(() => {
        assert.deepEqual(commands, ["subscribe", "unsubscribe", "subscribe", "message"], "the server gets the subscribe before the message")
        done()
      }, 150)
    }, 20)
  })

  // A message from a subscription created again before the first subscribe was confirmed waits for its postponed subscribe.
  consumerTest("a message from a subscription waiting for a postponed subscribe should reach the server after it", ({ consumer, server, assert, done }) => {
    const commands = []

    server.on("message", (message) => {
      const { command, identifier } = JSON.parse(message)
      commands.push(command)
      if (command === "subscribe") {
        setTimeout(() => {
          server.send(JSON.stringify({ identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 5)
      }
    })

    const first = consumer.subscriptions.create("waiting_notifications")
    first.unsubscribe()
    const second = consumer.subscriptions.create("waiting_notifications")
    assert.ok(second.perform("join"), "the message is accepted")

    setTimeout(() => {
      assert.ok(commands.includes("message"), "the message is sent")
      assert.ok(commands.lastIndexOf("subscribe") < commands.indexOf("message"), "the server gets the subscribe before the message")
      done()
    }, 250)
  })

  // A confirmation that restarts the cooldown delays the postponed subscribe to the new end of the cooldown, not by another full cooldown.
  consumerTest("a postponed subscribe should be sent when the cooldown ends", ({ consumer, server, assert, done }) => {
    ActionCable.Subscriptions.subscribeCooldownInterval = 200
    const start = Date.now()
    const subscribeTimes = []

    server.on("message", (message) => {
      const { command, identifier } = JSON.parse(message)
      if (command !== "subscribe") return

      subscribeTimes.push(Date.now() - start)
      setTimeout(() => {
        server.send(JSON.stringify({ identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
      }, 30)
    })

    const first = consumer.subscriptions.create("cooldown_notifications")
    first.unsubscribe()
    consumer.subscriptions.create("cooldown_notifications")

    setTimeout(() => {
      assert.equal(subscribeTimes.length, 2, "the postponed subscribe is sent")
      assert.ok(subscribeTimes[1] < 330, `the postponed subscribe is sent when the restarted cooldown ends (at ${subscribeTimes[1]}ms)`)
      done()
    }, 500)
  })

  // Messages held back for a postponed subscribe are dropped with their subscription, not sent for the next one.
  consumerTest("a message held back for a removed subscription should not be sent for the next one", ({ consumer, server, assert, done }) => {
    const messages = []

    server.on("message", (message) => {
      const { command, identifier, data } = JSON.parse(message)
      if (command === "message") messages.push(JSON.parse(data).action)
      if (command === "subscribe") {
        setTimeout(() => {
          server.send(JSON.stringify({ identifier, type: ActionCable.INTERNAL.message_types["confirmation"] }))
        }, 5)
      }
    })

    const first = consumer.subscriptions.create("dropped_notifications")
    first.unsubscribe()
    const second = consumer.subscriptions.create("dropped_notifications")
    second.perform("typing")
    second.unsubscribe()
    const third = consumer.subscriptions.create("dropped_notifications")
    third.perform("join")

    setTimeout(() => {
      assert.deepEqual(messages, ["join"], "only the message of the current subscription is sent")
      done()
    }, 250)
  })

  // Removing a subscription whose subscribe is postponed must not restart the cooldown, e.g. a stream replaced again and again.
  consumerTest("replacing a postponed subscription again and again should not hold its subscribe back forever", ({ consumer, server, assert, done }) => {
    let subscribeCommands = 0
    let unsubscribeCommands = 0

    server.on("message", (message) => {
      const { command } = JSON.parse(message)
      if (command === "subscribe") subscribeCommands++
      if (command === "unsubscribe") unsubscribeCommands++
    })

    let current = consumer.subscriptions.create("replaced_notifications")
    current.unsubscribe()
    current = consumer.subscriptions.create("replaced_notifications")

    const interval = setInterval(() => {
      current.unsubscribe()
      current = consumer.subscriptions.create("replaced_notifications")
    }, 20)

    setTimeout(() => {
      clearInterval(interval)
      assert.ok(subscribeCommands >= 2, `the postponed subscribe is sent while replacements go on (${subscribeCommands} subscribe commands)`)
      done()
    }, 200)
  })

  // Removing a subscription twice, e.g. from two teardown callbacks, must not send another unsubscribe.
  consumerTest("removing a subscription twice should not send another unsubscribe", ({ consumer, server, assert, done }) => {
    let unsubscribeCommands = 0

    server.on("message", (message) => {
      if (JSON.parse(message).command === "unsubscribe") unsubscribeCommands++
    })

    const first = consumer.subscriptions.create("twice_notifications")
    first.unsubscribe()
    first.unsubscribe()
    const second = consumer.subscriptions.create("twice_notifications")
    second.unsubscribe()
    second.unsubscribe()

    setTimeout(() => {
      assert.equal(unsubscribeCommands, 1, "one unsubscribe for the subscribe that was sent")
      done()
    }, 30)
  })

  // A message held back for a postponed subscribe goes out after the subscribe sent on reconnect if the connection was down when the cooldown ended.
  consumerTest("a message held back while the connection is down should be sent after the subscribe on reconnect", ({ consumer, server, assert, done }) => {
    const commands = []

    server.on("message", (message) => {
      const { command } = JSON.parse(message)
      commands.push(command)
    })

    const first = consumer.subscriptions.create("offline_notifications")
    first.unsubscribe()
    const second = consumer.subscriptions.create("offline_notifications")
    second.perform("join")

    const send = consumer.send
    setTimeout(() => {
      // The connection drops before the cooldown ends.
      consumer.send = () => false
      consumer.subscriptions.reset()
    }, 10)

    setTimeout(() => {
      consumer.send = send
      consumer.subscriptions.reload()

      setTimeout(() => {
        assert.deepEqual(commands, ["subscribe", "unsubscribe", "subscribe", "message"], "the message follows the subscribe sent on reconnect")
        done()
      }, 20)
    }, 100)
  })
})
