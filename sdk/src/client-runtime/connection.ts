import { ActorInvocationError, ActorSessionRejectedError, errorMessage } from "./errors.js"
import { isRecord, parseActorHostReply } from "./http.js"
import type { ActorSession } from "./session.js"
import { validateActorComponent, validateOrigin } from "./settings.js"
import type { ActorRpcTransport } from "./stub.js"

export interface ActorConnectionOptions {
    readonly actorName: string
    readonly actorId: string
    /** Fetches a session for this actor from your backend. Throw ActorSessionRejectedError to stop reconnecting. */
    readonly getSession: () => Promise<ActorSession>
}

export interface ActorConnectionDependencies {
    readonly WebSocket?: new (url: string, protocols: string[]) => WebSocket
    readonly now?: () => number
    readonly schedule?: (callback: () => void, delayMs: number) => () => void
    readonly random?: () => number
}

// Mirrors ActorConnection in actor/socket.ts, which this standalone runtime cannot import.
export interface ActorConnectionEventMap<Receive = unknown> {
    readonly open: { readonly type: "open" }
    readonly message: { readonly type: "message"; readonly data: Receive }
    readonly close: {
        readonly type: "close"
        readonly code: number
        readonly reason: string
        readonly wasClean: boolean
    }
    readonly error: { readonly type: "error" }
}

export interface ActorConnection<Send = unknown, Receive = Send> extends ActorRpcTransport {
    /** WebSocket state: 0 connecting, 1 open, 2 closing, 3 closed. */
    readonly readyState: number
    /** Sends a message to the actor's `onMessage`, queued until the socket is open. */
    send(data: Send): void
    close(code?: number, reason?: string): void
    addEventListener<Type extends keyof ActorConnectionEventMap<Receive>>(
        type: Type,
        listener: (event: ActorConnectionEventMap<Receive>[Type]) => void
    ): void
    removeEventListener<Type extends keyof ActorConnectionEventMap<Receive>>(
        type: Type,
        listener: (event: ActorConnectionEventMap<Receive>[Type]) => void
    ): void
}

const CONNECTING = 0
const OPEN = 1
const CLOSED = 3

interface PendingCall {
    readonly resolve: (value: unknown) => void
    readonly reject: (error: Error) => void
    sent: boolean
}

/**
 * One WebSocket to one actor, opened with a session from your backend. It carries method calls
 * and actor messages, which the actor handles in the order they are sent. The session is renewed
 * on the open socket 30 seconds before it expires.
 *
 * Each socket close emits `close`. After a drop it reconnects, with `readyState` back at 0, unless
 * the gateway closed it with a code from 4000 to 4099, which leaves it at 3. Calls in flight
 * when the socket closes fail with `outcome_unknown` and are not resent; calls made while disconnected are
 * sent once it reconnects.
 */
export class SessionConnection implements ActorConnection {
    readyState = CONNECTING
    private socket: WebSocket | undefined
    private readonly outbox: { frame: string; call?: number }[] = []
    private readonly calls = new Map<number, PendingCall>()
    private readonly listeners = new Map<keyof ActorConnectionEventMap, Set<(event: never) => void>>()
    private nextCall = 0
    private attempts = 0
    private cancelTimer: (() => void) | undefined
    private readonly WebSocket: new (url: string, protocols: string[]) => WebSocket
    private readonly now: () => number
    private readonly schedule: (callback: () => void, delayMs: number) => () => void
    private readonly random: () => number

    constructor(
        private readonly options: ActorConnectionOptions,
        dependencies: ActorConnectionDependencies = {}
    ) {
        validateActorComponent("actor name", options.actorName)
        validateActorComponent("actor ID", options.actorId)
        this.WebSocket = dependencies.WebSocket ?? globalThis.WebSocket
        this.now = dependencies.now ?? Date.now
        this.schedule =
            dependencies.schedule ??
            ((callback, delayMs) => {
                const timer = setTimeout(callback, delayMs)
                return () => clearTimeout(timer)
            })
        this.random = dependencies.random ?? Math.random
        void this.connect()
    }

    addEventListener<Type extends keyof ActorConnectionEventMap>(
        type: Type,
        listener: (event: ActorConnectionEventMap[Type]) => void
    ): void {
        const listeners = this.listeners.get(type) ?? new Set()
        listeners.add(listener)
        this.listeners.set(type, listeners)
    }

    removeEventListener<Type extends keyof ActorConnectionEventMap>(
        type: Type,
        listener: (event: ActorConnectionEventMap[Type]) => void
    ): void {
        this.listeners.get(type)?.delete(listener)
    }

    send(data: unknown): void {
        if (this.stopped) throw new Error("Actor connection is closed")
        this.write({ frame: JSON.stringify(data) })
    }

    invoke(actorName: string, actorId: string, method: string, args: readonly unknown[]): Promise<unknown> {
        if (actorName !== this.options.actorName || actorId !== this.options.actorId)
            throw new Error(`This connection is for ${this.options.actorName}/${this.options.actorId}`)
        if (this.stopped) return Promise.reject(new Error("Actor connection is closed"))
        const call = ++this.nextCall
        return new Promise((resolve, reject) => {
            const frame = JSON.stringify({ $call: call, method, args })
            this.calls.set(call, { resolve, reject, sent: false })
            this.write({ frame, call })
        })
    }

    close(code = 1000, reason = "closed by client"): void {
        this.stop(code, reason)
        this.socket?.close(code, reason)
    }

    private get stopped(): boolean {
        return this.readyState === CLOSED
    }

    private async connect(): Promise<void> {
        this.readyState = CONNECTING
        let session: ActorSession
        try {
            session = await this.options.getSession()
        } catch (error) {
            if (this.stopped) return
            if (error instanceof ActorSessionRejectedError) this.stop(4001, errorMessage(error))
            else this.retry()
            return
        }
        if (this.stopped) return
        let socket: WebSocket
        try {
            socket = new this.WebSocket(socketUrl(session, this.options), ["durable-actors", session.token])
        } catch (error) {
            this.stop(4000, errorMessage(error))
            return
        }
        this.socket = socket
        socket.onopen = () => this.opened(session)
        socket.onmessage = event => this.receive(String(event.data))
        socket.onerror = () => this.emit("error", { type: "error" })
        socket.onclose = event => this.dropped(socket, event.code, event.reason, event.wasClean)
    }

    private opened(session: ActorSession): void {
        this.readyState = OPEN
        this.attempts = 0
        for (const item of this.outbox.splice(0)) this.write(item)
        this.scheduleRenewal(session.expiresAtMs)
        this.emit("open", { type: "open" })
    }

    private write(item: { frame: string; call?: number }): void {
        if (this.readyState !== OPEN || !this.socket) {
            this.outbox.push(item)
            return
        }
        if (item.call !== undefined) {
            const call = this.calls.get(item.call)
            if (!call) return
            call.sent = true
        }
        this.socket.send(item.frame)
    }

    private receive(data: string): void {
        let message: unknown = data
        try {
            message = JSON.parse(data)
        } catch {}
        if (isRecord(message) && Object.hasOwn(message, "$auth")) return
        if (isRecord(message) && typeof message.$call === "number") {
            this.settle(message.$call, message.outcome)
            return
        }
        this.emit("message", { type: "message", data: message })
    }

    private settle(id: number, outcome: unknown): void {
        const call = this.calls.get(id)
        if (!call) return
        this.calls.delete(id)
        try {
            const reply = parseActorHostReply(outcome)
            if (reply.type === "completed") call.resolve(reply.result)
            else if (reply.type === "failed")
                call.reject(new ActorInvocationError(reply.code, String(id), reply.message))
            else call.reject(new ActorInvocationError("unavailable", String(id), "the actor did not run the call"))
        } catch (error) {
            call.reject(error as Error)
        }
    }

    private dropped(socket: WebSocket, code: number, reason: string, wasClean: boolean): void {
        if (socket !== this.socket) return
        this.socket = undefined
        this.cancelTimer?.()
        for (const [id, call] of this.calls)
            if (call.sent) {
                this.calls.delete(id)
                call.reject(
                    new ActorInvocationError(
                        "outcome_unknown",
                        String(id),
                        "the connection closed before the call's outcome arrived"
                    )
                )
            }
        if (this.stopped) return
        if (code >= 4000 && code < 4100) return this.stop(code, reason, wasClean)
        this.readyState = CONNECTING
        this.emit("close", { type: "close", code, reason, wasClean })
        if (this.stopped) return
        if (code >= 4100 && code < 4200) void this.connect()
        else this.retry()
    }

    private retry(): void {
        const delayMs = Math.min(10_000, 250 * 2 ** this.attempts++) * (0.8 + 0.4 * this.random())
        this.cancelTimer = this.schedule(() => void this.connect(), delayMs)
    }

    private scheduleRenewal(expiresAtMs: number): void {
        this.cancelTimer?.()
        const delayMs = Math.max(1_000, expiresAtMs - this.now() - 30_000)
        this.cancelTimer = this.schedule(() => void this.renew(expiresAtMs), delayMs)
    }

    private async renew(expiresAtMs: number): Promise<void> {
        const socket = this.socket
        let session: ActorSession
        try {
            session = await this.options.getSession()
        } catch (error) {
            if (socket !== this.socket || this.stopped) return
            if (error instanceof ActorSessionRejectedError) this.close()
            else if (expiresAtMs - this.now() > 5_000)
                this.cancelTimer = this.schedule(() => void this.renew(expiresAtMs), 5_000)
            return
        }
        if (!socket || socket !== this.socket || this.stopped) return
        socket.send(JSON.stringify({ $auth: session.token }))
        this.scheduleRenewal(session.expiresAtMs)
    }

    private stop(code: number, reason: string, wasClean = true): void {
        if (this.stopped) return
        this.readyState = CLOSED
        this.cancelTimer?.()
        for (const [id, call] of this.calls)
            call.reject(
                new ActorInvocationError(
                    call.sent ? "outcome_unknown" : "unavailable",
                    String(id),
                    `the connection closed: ${reason}`
                )
            )
        this.calls.clear()
        this.outbox.length = 0
        this.emit("close", { type: "close", code, reason, wasClean })
    }

    private emit<Type extends keyof ActorConnectionEventMap>(type: Type, event: ActorConnectionEventMap[Type]): void {
        for (const listener of this.listeners.get(type) ?? []) (listener as (event: unknown) => void)(event)
    }
}

/** Opens a connection to one actor for a browser or another untrusted client. */
export function connectActor<Send = unknown, Receive = Send>(
    options: ActorConnectionOptions
): ActorConnection<Send, Receive> {
    return new SessionConnection(options) as ActorConnection<Send, Receive>
}

function socketUrl(session: ActorSession, options: ActorConnectionOptions): string {
    const url = new URL("/v1/socket", validateOrigin(session.controlPlaneUrl))
    if (url.protocol !== "https:" && !["localhost", "127.0.0.1", "[::1]"].includes(url.hostname))
        throw new Error("Actor sessions require HTTPS outside localhost")
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:"
    url.searchParams.set("project", session.projectId)
    url.searchParams.set("actorName", options.actorName)
    url.searchParams.set("actorId", options.actorId)
    return url.toString()
}
