# TypeScript guide

## Before you start

```bash
bun install
bun run --bun --cwd sdk build
cd examples/bank-typescript
cp .env.example .env
```

## Defining an actor

Each bank account is an actor. An actor has fields and methods. The `@Persisted` property decorator saves a field each time you assign it.

To track a bank balance, define `src/actors.ts`:

```typescript
import { Actor, Persisted } from "durable-actors"

export class BankAccount extends Actor {
    @Persisted private balance = 0

    async getBalance(): Promise<number> {
        return this.balance
    }
}
```

## Generating a client

Start the local dev server from `examples/bank-typescript`. The first run downloads the runtime:

```bash
bun run --bun dev
```

Wait for `Ready`, then generate the client in a second terminal:

```bash
cd examples/bank-typescript
bun run --bun generate
```

This creates a `generated` folder with typed stubs for your actors. Each actor instance is addressed by an ID. Create a `client.ts` that gets the `demo` account and calls a method:

```typescript
import { actors } from "./generated/index.js"

const account = actors.BankAccount.get("demo")
console.log(await account.getBalance())
```

Run it with `bun run --bun client`, which runs `bun client.ts`. Bun loads `.env`, so the client connects to port 7111.

An actor starts when one of its methods is called, stays in memory while it is busy, and shuts down after sitting idle. Regenerate the client after changing an actor's methods.

## Ephemeral fields

Next, count the deposits made since the actor last woke up. The `@Ephemeral` decorator keeps a field in memory only while the actor is awake. It resets when the actor shuts down.

```typescript
import { Actor, Ephemeral, Persisted } from "durable-actors"

export class BankAccount extends Actor {
    @Persisted private balance = 0
    @Ephemeral private depositsSinceWake = 0

    async getBalance(): Promise<number> {
        return this.balance
    }
    async getDepositsSinceWake(): Promise<number> {
        return this.depositsSinceWake
    }
    async deposit(amount: number): Promise<number> {
        this.balance += amount
        this.depositsSinceWake += 1
        return this.balance
    }
}
```

## WebSocket messages

Actors handle WebSocket connections directly. The three type parameters of `Actor` describe each connection. Payloads are JSON.

- **Metadata** identifies the client. In this example, it is the `userId` passed when the client connects.
- **Incoming** messages are what a client can send. Here, `{ type: "ping" }`, which `onMessage` answers with the balance.
- **Outgoing** messages are what the actor sends, through either `socket.send` or `broadcast`. Here, `{ type: "balance", balance }`.

The example also uses:

- **Tags.** `setTags` labels one socket. `onConnect` tags each socket `"customer"`.
- **Automatic responses.** The gateway answers a raw text `ping` with `pong` without waking the actor. `onConnect` registers the pair. A JSON `{ type: "ping" }` still runs `onMessage`.
- **Broadcasts.** `broadcast` sends to every connected socket. `deposit` limits it to sockets tagged `"customer"`, and `onDisconnect` uses `except` to skip the socket that just left.
- **Individual sends.** `socket.send` sends to one socket. `onConnect` and `onMessage` use it to send that client the current balance.

```typescript
import { Actor, type ActorSocket, Ephemeral, Persisted } from "durable-actors"

export class BankAccount extends Actor<Metadata, Incoming, Outgoing> {
    @Persisted private balance = 0
    @Ephemeral private depositsSinceWake = 0

    async getBalance(): Promise<number> {
        return this.balance
    }
    async getDepositsSinceWake(): Promise<number> {
        return this.depositsSinceWake
    }
    async deposit(amount: number): Promise<number> {
        this.balance += amount
        this.depositsSinceWake += 1
        this.broadcast({ type: "balance", balance: this.balance }, { tags: ["customer"] })
        return this.balance
    }
    async onConnect(socket: Socket): Promise<void> {
        socket.setTags("customer")
        this.setWebSocketAutoResponse({ request: "ping", response: "pong" })
        socket.send({ type: "balance", balance: this.balance })
    }
    async onMessage(socket: Socket): Promise<void> {
        socket.send({ type: "balance", balance: this.balance })
    }
    async onDisconnect(socket: Socket): Promise<void> {
        this.broadcast({ type: "balance", balance: this.balance }, { except: socket })
    }
}

type Metadata = { userId: string }
type Incoming = { type: "ping" }
type Outgoing = { type: "balance"; balance: number }
type Socket = ActorSocket<Metadata, Outgoing>
```

## Emitting state

`@Emittable` publishes a public `@Persisted` field to every connected client, so `balance` becomes public:

- When a client connects, it receives a `state` message with the current emitted fields, here `message.state.balance`.
- After a successful call changes the field, clients receive a `state_update` message with the changes.

```typescript
import { Actor, type ActorSocket, Emittable, Ephemeral, Persisted } from "durable-actors"

export class BankAccount extends Actor<Metadata, Incoming, Outgoing> {
    @Persisted @Emittable balance = 0
    @Ephemeral private depositsSinceWake = 0

    async getBalance(): Promise<number> {
        return this.balance
    }
    async getDepositsSinceWake(): Promise<number> {
        return this.depositsSinceWake
    }
    async deposit(amount: number): Promise<number> {
        this.balance += amount
        this.depositsSinceWake += 1
        this.broadcast({ type: "balance", balance: this.balance }, { tags: ["customer"] })
        return this.balance
    }
    async onConnect(socket: Socket): Promise<void> {
        socket.setTags("customer")
        this.setWebSocketAutoResponse({ request: "ping", response: "pong" })
        socket.send({ type: "balance", balance: this.balance })
    }
    async onMessage(socket: Socket): Promise<void> {
        socket.send({ type: "balance", balance: this.balance })
    }
    async onDisconnect(socket: Socket): Promise<void> {
        this.broadcast({ type: "balance", balance: this.balance }, { except: socket })
    }
}

type Metadata = { userId: string }
type Incoming = { type: "ping" }
type Outgoing = { type: "balance"; balance: number }
type Socket = ActorSocket<Metadata, Outgoing>
```

Clients connect with an actor session; see [Calling actors from a browser](#calling-actors-from-a-browser). A backend can instead hand a client a raw socket URL from `prepareWebsocket({ actorId, metadata })`; the client opens its `websocketUrl` before `connectByMs`, and that socket stays authorized until it closes.

## Calling actors from a browser

A browser talks to one actor directly with a short-lived session. Your backend checks the user's access, then issues a session that covers only that actor:

```typescript
import { actors } from "./generated/index.js"

const session = await actors.BankAccount.prepareSession({
    actorId: "demo",
    subject: "ada",
    metadata: { role: "viewer" }
})
```

Issuing a session needs `DURABLE_ACTORS_SECRET`. A session lasts at most five minutes. Return it to the browser, which opens one connection to the actor for both method calls and messages:

```typescript
import { actors, connectActor } from "./generated/index.js"

const connection = connectActor({
    actorName: "BankAccount",
    actorId: "demo",
    getSession: async () => (await fetch("/api/actor-session?account=demo")).json()
})
connection.addEventListener("message", event => console.log(event.data))
const account = actors.BankAccount.get("demo", connection)
console.log(await account.getBalance())
```

The connection is the SDK's `ActorConnection`, which follows the WebSocket API: `readyState`, `send`, `close`, and `addEventListener` for `open`, `message`, `close` and `error`. It also carries method calls. The token travels in the `Sec-WebSocket-Protocol` header, not the URL. The actor handles calls and messages in the order the browser sends them, and sees the session's `metadata` as the socket's metadata.

- **Renewal.** 30 seconds before a session expires, the connection gets a new one from `getSession` and sends it on the open socket. A renewal must be for the same subject; one with different metadata closes the socket with code 4102, and the connection reconnects with it.
- **Expiry.** A socket whose session expires without a renewal closes with code 4101, and the connection reconnects with a new session. To cut off a user, stop issuing their sessions; their access ends within one session lifetime. Throw `ActorSessionRejectedError` from `getSession` to stop reconnecting.
- **Revocation.** `await actors.Document.revokeSessions({ actorId: "doc-42", subject: "user-7" })` closes the user's open sockets on the actor at once with code 4004, or every user's when `subject` is omitted, and the connections do not reconnect. A session already issued stays valid until it expires, so stop renewing it; mint shorter sessions for a shorter window.
- **Drops.** The connection reconnects after a drop, except after a close code from 4000 to 4099. Calls in flight fail with `outcome_unknown` and are not resent.

To call without a socket, `createActorSessionTransport({ projectId, getSession })` sends each call over HTTPS with the same session.

### Calling an actor over HTTP

A session also works without the SDK, for example in a link an agent or tool follows. Give the caller the session's `controlPlaneUrl`, `projectId` and `token`, then each call is one POST:

```bash
curl -X POST "$CONTROL_PLANE_URL/v1/projects/$PROJECT_ID/actors/Document/doc-42/invoke" \
  -H "Authorization: Bearer $SESSION_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"method": "saveHtml", "args": ["<h1>Hello</h1>"]}'
```

The reply is `{"outcome": {"type": "completed", "result": ...}}`, or an outcome such as `{"type": "failed", "code": "actor_error", "message": ...}`. `requestId` is optional and labels the call in request history; the server generates one when it is missing. Browsers can make the same call from any origin.

A method reads the session's `subject` and `metadata` from `this.caller`, which is `undefined` for calls from your backend:

```typescript
@Persisted private lastReader = ""

async getBalance(): Promise<number> {
    this.lastReader = this.caller?.subject ?? "backend"
    return this.balance
}
```

## Using @Resource

It's common to tie a Durable Actor with other pieces of infra such as a Sandbox or a Coding Harness. The problem, is that those have a different lifecycle (ex: sandboxes can be up for days). In order to simplify the core logic of your actor, you can create Resources and tie them to the lifecycle of the Durable Actor.

First, create you resource:

```typescript
class ModalSandbox implements ActorResource {
    private _sandbox: Sandbox | undefined;

    get sandbox(): Sandbox {
        if (this._sandbox === undefined) {
            throw new Error("Sandbox not created")
        }
        return this._sandbox
    }

    constructor(private readonly db: ActorDatabase) {
        this.modal = new ModalClient({
            tokenId: process.env.MODAL_TOKEN_ID,
            tokenSecret: process.env.MODAL_TOKEN_SECRET,
        });

        this.resourceKV = new ResourceKV(this.db, "modal_sandbox")
    }

    async onResume(): Promise<void> {
        // check if sandbox is up, start a new one if not
    }

    async onGracefulShutdown(): Promise<void> {
        // nice to have cleanup, not called when actor crashes.
    }
}
```

Then link it to your actor:

```typescript
export class PiAgent extends Actor<null, string, Outgoing> {
    @Resource private sandbox = new ModalSandbox(this.db)

    async snapshot() {
        this.sandbox.snapshot() // this is guaranteed to be available, no need to check and handle the edge case every time.
    }
}
```

## Scheduling an alarm

Each actor has one alarm. Setting it again replaces the previous timestamp. When the timestamp is due, the runtime wakes the actor and runs `onAlarm`.

```typescript
import { Actor, type ActorAlarmInfo, Persisted } from "durable-actors"

export class Reminder extends Actor {
    @Persisted private sent = false

    async schedule(delayMs: number): Promise<void> {
        this.alarm.set(Date.now() + delayMs)
    }

    async onAlarm(alarm: ActorAlarmInfo): Promise<void> {
        if (alarm.retryCount > 3) console.warn("reminder keeps failing")
        this.sent = true
    }
}
```

- `onAlarm` may run for up to 15 minutes.
- If `onAlarm` throws or does not finish, the runtime retries it up to 6 times with exponential backoff, starting 2 seconds after the first failure. `alarm.isRetry` and `alarm.retryCount` describe the attempt. After the last retry, the alarm is cleared.
- Setting a new alarm cancels the retries of the previous one.
- An alarm can run more than once, for example when an attempt times out after its writes were saved. Make `onAlarm` safe to repeat.

## Interleaving calls

An actor runs one call at a time, in the order calls reach it. Method calls, socket events and alarms share one queue, and a call holds the actor until it finishes, including across an `await`. A socket's messages reach `onMessage` in the order the client sent them, each after the previous one finishes. Two clients updating the same state therefore never overlap, and the actor needs no locks or outbox to order their writes.

`@Interleave` lets other calls run while that method awaits.

Add a second actor for wire transfers to `src/actors.ts`:

```typescript
import { Actor, Emittable, Interleave, Persisted } from "durable-actors"

const clearingNetwork = {
    async submit(reference: string): Promise<string> {
        return `receipt:${reference}`
    }
}

export class Wire extends Actor {
    @Persisted @Emittable status = "requested"

    async getStatus(): Promise<string> {
        return this.status
    }
    @Interleave
    async submit(reference: string): Promise<string> {
        const receipt = await clearingNetwork.submit(reference)
        this.status = "submitted"
        return receipt
    }
}
```

`getStatus` can run while `submit` waits on the clearing network.

Once any method in a class uses `@Interleave`, `this.db.transaction` throws in that class, because overlapping calls may already have used the changes it would roll back.

## Using SQLite

Each actor has its own SQLite database at `this.db`. `this.db.exec(sql, ...bindings)` runs one statement and returns its rows. Here, `deposit` records each deposit in a ledger table:

```typescript
import { Actor, Emittable, Persisted } from "durable-actors"

export class BankAccount extends Actor {
    @Persisted @Emittable balance = 0

    async deposit(amount: number): Promise<number> {
        this.db.exec("CREATE TABLE IF NOT EXISTS ledger (amount INTEGER)")
        this.balance += amount
        this.db.exec("INSERT INTO ledger (amount) VALUES (?)", amount)
        return this.balance
    }
}
```

- Each SQL write and each `@Persisted` assignment is saved as it happens, so progress survives a crash mid-method. If the method throws, writes made before the error stay saved.
- `await this.db.transaction(async () => { ... })` rolls back only the SQL and `@Persisted` writes inside it when it throws, and rethrows; the method can catch the error and continue. Transactions nest. Writes inside a transaction are saved together when it completes.
- Assigning a `@Persisted` field writes its JSON value through the same SQL execution path as `this.db.exec()`.
- Reassign objects and arrays to persist changes: `this.messages = [...this.messages, message]`. Nested mutations such as `this.messages.push(message)` only change memory; they are not saved, even at method completion. Assign `undefined` to remove a saved field value rather than using `delete`.
- Saved fields are restored before persistence tracking begins. Defaults are inserted only for fields missing from SQLite, so adding a persisted property initializes existing actors without replacing their saved values. Initialization does not delete existing rows.
- A new actor saves its defaults with its first write. Until then, defaults computed at construction, such as `Date.now()` or a random ID, can differ between activations.
- Bind values with `?` placeholders. Values can be strings, numbers, bigints, byte arrays, or `null`.
- `exec` keys each row by column name, so a result with duplicate names (such as `SELECT a.id, b.id` from a join) keeps only the last. `this.db.query(sql, ...bindings)` returns `{ columns, rows }` with each row as an array in column order. ORM drivers that read rows by position build on `query`; for Drizzle, use [`durable-actors/drizzle`](#using-drizzle).
- Actor constructors must accept the opaque `ActorContext` and pass it to `super(context)` before using `this`. Classes without a constructor forward the context automatically.
- `this.db` and `this.id` are available after `super(context)` in constructors and in field initializers, methods, and socket hooks. SQLite is restored before construction; `@Persisted` fields are hydrated afterward.
- Keep constructor and field-initializer SQL synchronous and repeatable (for example, `CREATE TABLE IF NOT EXISTS`): both run again when actors are restored. Their writes commit with the next successful method or socket hook; a throwing constructor or initializer rolls them back.

Here, `withdraw` rejects an overdraft without failing the call. The trigger aborts the insert, the transaction rolls back the ledger row and the balance change, and the method returns the unchanged balance:

```typescript
import { Actor, Persisted } from "durable-actors"

export class Account extends Actor {
    @Persisted balance = 100

    async withdraw(amount: number): Promise<{ ok: boolean; balance: number }> {
        this.db.exec("CREATE TABLE IF NOT EXISTS ledger (amount INTEGER CHECK (amount <= 100))")
        try {
            await this.db.transaction(async () => {
                this.balance -= amount
                this.db.exec("INSERT INTO ledger (amount) VALUES (?)", amount)
            })
            return { ok: true, balance: this.balance }
        } catch {
            return { ok: false, balance: this.balance }
        }
    }
}
```

```typescript
import { Actor, type ActorContext } from "durable-actors"

export class Ledger extends Actor {
    constructor(context: ActorContext) {
        super(context)
        this.db.exec("CREATE TABLE IF NOT EXISTS entries (amount INTEGER)")
    }
}
```

- The runtime owns transactions and the database file, so `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`, `ATTACH`, `DETACH`, and `VACUUM` are rejected. Use `this.db.transaction` for a nested transaction.
- Each actor's database holds up to 10 GB. A write that would grow it further fails with `database or disk is full`, and the actor keeps running; delete rows to make room.
- The only allowed PRAGMAs are `table_info`, `table_xinfo`, `index_info`, `index_xinfo`, `index_list`, `foreign_key_list`, `foreign_key_check`, `integrity_check`, `quick_check`, and `user_version`.
- Names beginning with `__terse_` or `_litestream_` are reserved.

## Using Drizzle

`durable-actors/drizzle` runs [Drizzle ORM](https://orm.drizzle.team) over `this.db`. Drizzle builds and maps every query; the adapter executes its SQL with `this.db.query` and runs its transactions with `this.db.transaction`. Install Drizzle in the actor project:

```bash
bun add drizzle-orm
bun add -d drizzle-kit
```

Generate migrations with drizzle-kit's `durable-sqlite` driver, which bundles them into `drizzle/migrations.js`:

```typescript
// drizzle.config.ts
import { defineConfig } from "drizzle-kit"

export default defineConfig({ dialect: "sqlite", driver: "durable-sqlite", schema: "./src/schema.ts", out: "./drizzle" })
```

Run `bunx drizzle-kit generate` after each schema change. Declare the generated module's type once, in `drizzle/migrations.d.ts`:

```typescript
import type { DrizzleMigrations } from "durable-actors/drizzle"
declare const migrations: DrizzleMigrations
export default migrations
```

Apply migrations in the constructor, then query with Drizzle:

```typescript
import { Actor, type ActorContext, Ephemeral } from "durable-actors"
import { drizzle, migrate } from "durable-actors/drizzle"
import { eq } from "drizzle-orm"

import migrations from "../drizzle/migrations.js"
import * as schema from "./schema.js"

type Author = typeof schema.authors.$inferSelect
type Book = typeof schema.books.$inferSelect

export class Library extends Actor {
    @Ephemeral private readonly orm = drizzle(this.db, { schema })

    constructor(context: ActorContext) {
        super(context)
        migrate(this.db, migrations)
    }

    async add(author: string, title: string): Promise<number | null> {
        try {
            return await this.orm.transaction(async tx => {
                const [written] = await tx.insert(schema.authors).values({ name: author }).returning()
                const [book] = await tx.insert(schema.books).values({ authorId: written!.id, title }).returning()
                return book!.id
            })
        } catch {
            return null
        }
    }

    async byAuthor(name: string): Promise<(Author & { books: Book[] }) | null> {
        const author = await this.orm.query.authors.findFirst({
            where: eq(schema.authors.name, name),
            with: { books: true }
        })
        return author ?? null
    }
}
```

- `migrate` applies pending migrations once, in journal order, and records them in `__drizzle_migrations`. It is synchronous, so the constructor rule above applies: its writes commit with the next successful method.
- `transaction` is `this.db.transaction`: a throwing transaction rolls back its SQL and `@Persisted` writes, and the method continues. Transactions nest, and `tx.rollback()` rolls back the enclosing transaction. Classes with `@Interleave` cannot open them.
- `batch` applies all of its statements or none.
- Give public methods explicit return types built from `$inferSelect`. Drizzle's inferred query result types carry symbol keys, which the actor contract rejects.
- Raw queries follow Drizzle's `sqlite-proxy` driver: ``db.all(sql`...`)`` and ``db.get(sql`...`)`` return rows as arrays. Use `this.db.exec` for rows keyed by column name.
- Actor builds bundle `durable-actors/drizzle` with the project's own `drizzle-orm` and load `.sql` imports as text.

## Configuring actor resources

`@Compute` overrides the deployment's default resources for one actor class:

```typescript
import { Actor, Compute, Emittable, Persisted } from "durable-actors"

@Compute({ cpu: 0.5, cpuLimit: 2, memoryMiB: 512, idleTimeoutMs: 60_000 })
export class BankAccount extends Actor {
    @Persisted @Emittable balance = 0
}
```

`cpu` and `memoryMiB` are requests; `cpuLimit` and `memoryLimitMiB` cap them and must be at least the request. An omitted limit inherits the server default, which may leave CPU uncapped, and is raised to fit your request. The server rejects deployments outside its configured range. In a Firecracker microVM, an actor that uses more memory than its limit is stopped: the call in flight fails with the code `out_of_memory`, and the next call starts the actor again from its saved state. Actors without `@Compute` resources start on prewarmed sandboxes, as do sizes the server keeps a spare tier for; other sizes start a new sandbox.

`requestTimeoutMs` limits each call, WebSocket event and alarm, from 1000 to 900000 ms (the default). A call past its limit fails with the code `timed_out`, and the next call starts the actor again from its saved state.


## Using Unchecked<> 

A lof of the types found in Pi-durable, Vercel ai-sdk etc..are serializable but their type information is very complex.

You can opt out of type generation for these types to make your generated client mark them as `unknown`. 

This is actually how pi-durable suggests getting their `op` messages across the the wire.

```typescript
import { Op } from "@earendil-works/chord/delta";
import { ConversationView } from "@earendil-works/pi-durable"

type Outgoing =
| { type: "view"; view: Unchecked<ConversationView> }
| { type: "ops"; ops: Unchecked<readonly Op[]> }

export class PiAgent extends Actor<null, string, Outgoing> {}

```

And then on your client:

```typescript
import { applyImmutable, type Op } from "@earendil-works/chord/delta";
import type { ConversationView } from "@earendil-works/pi-durable";

socket.onmessage = ({ data }) => {
    if (current === this.generation) this.receive(JSON.parse(data));
};

receive(event: Outgoing) {
    if ("status" in event) {
      this.update({ preview: event });
    } else if (event.type === "view") {
      this.update({ connection: "connected", view: event.view as ConversationView });
    } else if (this.snapshot.view) {
        this.update({ view: applyImmutable(this.snapshot.view, event.ops as readonly Op[]) });
    }
}

```

This **only** impacts the client generation process. You still get full type-safety within the actor!