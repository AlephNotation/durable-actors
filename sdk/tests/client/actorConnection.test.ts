import assert from "node:assert/strict"
import { test } from "node:test"

import type { ActorConnection } from "../../src/actor/socket.js"
import { SessionConnection, connectActor } from "../../src/client-runtime/connection.js"
import { ActorInvocationError, ActorSessionRejectedError } from "../../src/client-runtime/errors.js"
import type { ActorSession } from "../../src/client-runtime/session.js"
import type { JsonValue } from "../../src/json.js"

test("calls and messages share one socket opened with the session token", async () => {
    const f = fixture()
    const connection = f.connect()
    const received: unknown[] = []
    connection.addEventListener("message", event => received.push(event.data))
    const call = connection.invoke("Room", "one", "addStroke", [{ x: 1 }])
    connection.send({ type: "cursor" })
    const socket = await f.opened()
    assert.equal(socket.url, "ws://localhost:7100/v1/socket?project=demo&actorName=Room&actorId=one")
    assert.deepEqual(socket.protocols, ["durable-actors", "token-1"])
    assert.deepEqual(
        socket.sent.map(frame => JSON.parse(frame)),
        [{ $call: 1, method: "addStroke", args: [{ x: 1 }] }, { type: "cursor" }]
    )
    socket.receive({ type: "stroke" })
    socket.receive({ $call: 1, outcome: { type: "completed", result: 7 } })
    assert.equal(await call, 7)
    assert.deepEqual(received, [{ type: "stroke" }])
    const denied = connection.invoke("Room", "one", "clear", [])
    socket.receive({ $call: 2, outcome: { type: "failed", code: "forbidden", message: "not allowed" } })
    await assert.rejects(denied, invocationError("forbidden"))
})

test("calls that fail to serialize do not accumulate on a live socket", async () => {
    const f = fixture()
    const connection = f.connect()
    const socket = await f.opened()
    const pending = connection.invoke("Room", "one", "read", [])
    const cyclic: unknown[] = []
    cyclic.push(cyclic)

    await assert.rejects(connection.invoke("Room", "one", "addStroke", [cyclic]), TypeError)

    assert.equal(connection["calls"].size, 1)
    assert.equal(socket.sent.length, 1)
    socket.receive({ $call: 1, outcome: { type: "completed", result: 7 } })
    assert.equal(await pending, 7)
})

test("the session is renewed on the open socket before it expires", async () => {
    const f = fixture()
    f.connect()
    const socket = await f.opened()
    assert.equal(f.timers.at(-1)?.delayMs, 270_000)
    await f.fire()
    assert.deepEqual(JSON.parse(socket.sent.at(-1)!), { $auth: "token-2" })
    assert.equal(f.sockets.length, 1)
})

test("an expired session reconnects at once and fails calls whose outcome is unknown", async () => {
    const f = fixture()
    const connection = f.connect()
    const socket = await f.opened()
    const call = connection.invoke("Room", "one", "addStroke", [])
    socket.close(4101, "session expired")
    await assert.rejects(call, invocationError("outcome_unknown"))
    const reconnected = await f.opened()
    assert.deepEqual(reconnected.protocols, ["durable-actors", "token-2"])
})

for (const code of [1006, 4101]) {
    test(`closing from a ${code} close listener stops reconnecting`, async () => {
        const f = fixture()
        const connection = f.connect()
        const socket = await f.opened()
        const timerCount = f.timers.length
        const states: number[] = []
        connection.addEventListener("close", event => {
            if (event.code !== code) return
            states.push(connection.readyState)
            connection.close()
        })

        socket.close(code)
        await new Promise(resolve => setImmediate(resolve))

        assert.deepEqual(
            { states, readyState: connection.readyState, timers: f.timers.length, sockets: f.sockets.length },
            { states: [0], readyState: 3, timers: timerCount, sockets: 1 }
        )
    })
}

test("rejected sessions and 4000-range closes stop reconnecting", async () => {
    const f = fixture()
    const connection = f.connect()
    const socket = await f.opened()
    const closes: number[] = []
    connection.addEventListener("close", close => closes.push(close.code))
    socket.close(4003, "session renewal rejected")
    assert.equal(connection.readyState, 3)
    assert.deepEqual(closes, [4003])
    assert.equal(f.sockets.length, 1)

    const rejected = fixture({ reject: true })
    const refused = rejected.connect()
    await new Promise(resolve => setImmediate(resolve))
    assert.equal(refused.readyState, 3)
    assert.equal(rejected.sockets.length, 0)
})

test("a revoked session closes with 4004 and does not reconnect", async () => {
    const f = fixture()
    const connection = f.connect()
    const socket = await f.opened()
    socket.close(4004, "session revoked")
    await new Promise(resolve => setImmediate(resolve))
    assert.equal(connection.readyState, 3)
    assert.equal(f.sockets.length, 1)
})

test("closing or reconnecting ignores session requests that finish later", async () => {
    let fail: (error: Error) => void = () => {}
    const sockets: FakeSocket[] = []
    const timers: unknown[] = []
    const connection = new SessionConnection(
        {
            actorName: "Room",
            actorId: "one",
            getSession: () => new Promise((_, reject) => (fail = reject))
        },
        {
            WebSocket: class extends FakeSocket {
                constructor(url: string, protocols: string[]) {
                    super(url, protocols)
                    sockets.push(this)
                }
            } as unknown as new (url: string, protocols: string[]) => WebSocket,
            schedule: callback => {
                timers.push(callback)
                return () => {}
            }
        }
    )
    connection.close()
    fail(new Error("network down"))
    await new Promise(resolve => setImmediate(resolve))
    assert.equal(connection.readyState, 3)
    assert.deepEqual([sockets.length, timers.length], [0, 0])

    const f = fixture()
    const live = f.connect()
    const first = await f.opened()
    const renewal = f.fire()
    first.close(1006, "dropped")
    await renewal
    assert.deepEqual(first.sent, [])
    assert.equal(live.readyState, 0)
})

function fixture(options: { reject?: boolean } = {}) {
    let sessions = 0
    let opened = 0
    let now = 1_000_000
    const sockets: FakeSocket[] = []
    const timers: { callback: () => void; delayMs: number }[] = []
    const getSession = async (): Promise<ActorSession> => {
        if (options.reject) throw new ActorSessionRejectedError("no access")
        sessions += 1
        return {
            projectId: "demo",
            controlPlaneUrl: "http://localhost:7100",
            token: `token-${sessions}`,
            expiresAtMs: now + 300_000
        }
    }
    class Socket extends FakeSocket {
        constructor(url: string, protocols: string[]) {
            super(url, protocols)
            sockets.push(this)
        }
    }
    return {
        sockets,
        timers,
        connect: () =>
            new SessionConnection(
                { actorName: "Room", actorId: "one", getSession },
                {
                    WebSocket: Socket as unknown as new (url: string, protocols: string[]) => WebSocket,
                    now: () => now,
                    random: () => 0.5,
                    schedule: (callback, delayMs) => {
                        timers.push({ callback, delayMs })
                        return () => {}
                    }
                }
            ),
        async opened() {
            while (sockets.length <= opened) await new Promise(resolve => setImmediate(resolve))
            const socket = sockets[opened++]!
            socket.open()
            return socket
        },
        async fire() {
            const timer = timers.at(-1)!
            now += timer.delayMs
            timer.callback()
            await new Promise(resolve => setImmediate(resolve))
        }
    }
}

class FakeSocket {
    readonly sent: string[] = []
    onopen: (() => void) | null = null
    onmessage: ((event: { data: string }) => void) | null = null
    onclose: ((event: { code: number; reason: string }) => void) | null = null

    constructor(
        readonly url: string,
        readonly protocols: string[]
    ) {}

    send(frame: string) {
        this.sent.push(frame)
    }
    open() {
        this.onopen?.()
    }
    receive(message: unknown) {
        this.onmessage?.({ data: JSON.stringify(message) })
    }
    close(code = 1000, reason = "") {
        this.onclose?.({ code, reason })
    }
}

test("connectActor returns the SDK's ActorConnection", () => {
    const connection: ActorConnection = connectActor<JsonValue>({
        actorName: "Room",
        actorId: "one",
        getSession: () => new Promise(() => {})
    })
    const listener = () => {}
    connection.addEventListener("open", listener)
    connection.removeEventListener("open", listener)
    connection.close()
    assert.equal(connection.readyState, 3)
})

test("explicit close leaves the outcome of a sent call unknown", async () => {
    const f = fixture()
    const connection = f.connect()
    const socket = await f.opened()
    const call = connection.invoke("Room", "one", "addStroke", [])
    assert.deepEqual(
        socket.sent.map(frame => JSON.parse(frame)),
        [{ $call: 1, method: "addStroke", args: [] }]
    )

    connection.close()

    await assert.rejects(call, invocationError("outcome_unknown"))
})

test("explicit close reports an unsent call as unavailable", async () => {
    const f = fixture()
    const connection = f.connect()
    const call = connection.invoke("Room", "one", "addStroke", [])

    connection.close()

    await assert.rejects(call, invocationError("unavailable"))
    assert.equal(f.sockets.length, 0)
})

function invocationError(code: string) {
    return (error: unknown) => error instanceof ActorInvocationError && error.code === code
}
