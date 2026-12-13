import { type ReactNode, useEffect, useState } from "react"

import { AlertCircle, Braces, Download, Loader2, Play, Table2, TableProperties, TerminalSquare, WandSparkles } from "lucide-react"

import { useData } from "../../client/DatatContext.js"
import { DataClient, type DataRows } from "../../client/dataClient.js"
import { cn } from "../../lib/utils.js"
import { Button } from "../ui/button.js"
import { SectionCard } from "../ui/sectionCard.js"
import { Skeleton } from "../ui/skeleton.js"

import { FieldsView } from "./fieldsView.js"
import { SqlEditor, type SqlSchema, formatSql } from "./sqlEditor.js"

const schemaSql = `SELECT m.name, m.type, p.name FROM sqlite_schema m JOIN pragma_table_info(m.name) p
WHERE m.type IN ('table', 'view') AND m.name NOT LIKE 'sqlite\\_%' ESCAPE '\\' AND m.name NOT LIKE '\\_litestream\\_%' ESCAPE '\\' AND m.name NOT IN ('__terse_requests', '__terse_recent_requests')
ORDER BY m.name, p.cid`

type Actor = { actorName: string; actorId: string }

/** Read-only SQL and export for the instance's live database. */
export function DatabaseTab(actor: Actor) {
    const { baseUrl } = useData()
    const [client] = useState(() => new DataClient(baseUrl))
    return <QuerySection client={client} actor={actor} />
}

const fieldsTable = "__terse_fields"
/** How long a query runs before it shows as running, so fast ones swap in without a flash. */
const runningDelayMs = 150

type Outcome = { kind: "rows"; rows: DataRows; tookMs: number } | { kind: "error"; message: string }

function QuerySection({ client, actor }: { client: DataClient; actor: Actor }) {
    const [tables, setTables] = useState<string[] | null>(null)
    const [tablesError, setTablesError] = useState<string | null>(null)
    const [schema, setSchema] = useState<SqlSchema>({})
    const [fieldCount, setFieldCount] = useState<number | null | "none">(null)
    const [view, setView] = useState<"sql" | "fields">("sql")
    const [sql, setSql] = useState("")
    const [outcome, setOutcome] = useState<Outcome | null>(null)
    const [startedAt, setStartedAt] = useState<number | null>(null)
    const [exporting, setExporting] = useState(false)
    const [exportError, setExportError] = useState<string | null>(null)

    useEffect(() => {
        client.query(actor, schemaSql).then(
            listed => {
                const { tables, schema } = readSchema(listed)
                setTables(tables)
                setSchema(schema)
                if (tables[0]) setSql(current => current || tableQuery(tables[0]!))
                if (!listed.rows.some(([name]) => name === fieldsTable)) return setFieldCount("none")
                client.query(actor, `SELECT count(*) FROM ${fieldsTable}`).then(
                    counted => setFieldCount(Number(counted.rows[0]?.[0] ?? 0)),
                    () => setFieldCount(null)
                )
            },
            error => setTablesError(message(error))
        )
    }, [client, actor.actorName, actor.actorId])

    async function run(text: string) {
        if (!text.trim() || startedAt !== null) return
        setView("sql")
        setSql(text)
        const started = performance.now()
        setStartedAt(started)
        try {
            setOutcome({ kind: "rows", rows: await client.query(actor, text), tookMs: performance.now() - started })
        } catch (error) {
            setOutcome({ kind: "error", message: message(error) })
        } finally {
            setStartedAt(null)
        }
    }

    async function download() {
        setExporting(true)
        setExportError(null)
        try {
            window.location.assign(await client.export(actor))
        } catch (error) {
            setExportError(message(error))
        } finally {
            setExporting(false)
        }
    }

    const selected = view === "sql" ? tableIn(sql) : undefined
    const running = startedAt !== null
    return (
        <SectionCard
            title="Query"
            description={
                <>
                    Read-only SQL on the <span className="font-medium text-foreground">live database</span>. Opening this tab wakes the instance.
                </>
            }
            aside={
                <div className="flex flex-col items-end gap-1">
                    <Button size="sm" variant="outline" disabled={exporting} onClick={() => void download()}>
                        <Download />
                        {exporting ? "Exporting…" : "Export .sqlite"}
                    </Button>
                    {exportError && <p className="text-xs text-destructive">{exportError}</p>}
                </div>
            }
            className="pb-5"
        >
            <div className="mt-4 grid gap-4 md:grid-cols-[200px_minmax(0,1fr)]">
                <nav aria-label="Database contents" className="flex flex-col gap-0.5">
                    {fieldCount !== "none" && (
                        <>
                            <p className="mb-1.5 text-[11px] font-medium tracking-wide text-muted-foreground uppercase">State</p>
                            <SidebarItem icon={<Braces />} current={view === "fields"} onClick={() => setView("fields")} mono={false}>
                                <span className="flex-1">Fields</span>
                                {typeof fieldCount === "number" && <span className="text-[11px] text-muted-foreground tabular-nums">{fieldCount}</span>}
                            </SidebarItem>
                            <div className="h-3" />
                        </>
                    )}
                    <p className="mb-1.5 text-[11px] font-medium tracking-wide text-muted-foreground uppercase">Tables</p>
                    {tablesError ? (
                        <p className="text-[13px] text-destructive">{tablesError}</p>
                    ) : tables === null ? (
                        [0, 1, 2].map(index => <Skeleton key={index} className="h-7 w-full" />)
                    ) : tables.length === 0 ? (
                        <p className="text-[13px] text-muted-foreground">No tables yet. They appear once the instance creates one.</p>
                    ) : (
                        tables.map(name => (
                            <SidebarItem key={name} icon={<Table2 />} current={name === selected} onClick={() => void run(tableQuery(name))}>
                                <span className="truncate">{name}</span>
                            </SidebarItem>
                        ))
                    )}
                </nav>
                {view === "fields" ? (
                    <FieldsView client={client} actor={actor} />
                ) : (
                    <div className="flex min-w-0 flex-col gap-3">
                        <form
                            className="overflow-hidden rounded-lg border focus-within:ring-2 focus-within:ring-ring/50"
                            onSubmit={event => {
                                event.preventDefault()
                                void run(sql)
                            }}
                        >
                            <SqlEditor value={sql} onChange={setSql} onRun={text => void run(text)} schema={schema} />
                            <div className="flex items-center justify-between gap-3 border-t bg-muted/40 px-3 py-2">
                                <p className="text-xs text-muted-foreground">Read-only · up to 1,000 rows · ⌘↵ to run · ⇧⌥F to format</p>
                                <div className="flex gap-1.5">
                                    <Button type="button" size="sm" variant="ghost" disabled={!sql.trim()} onClick={() => setSql(formatSql(sql))}>
                                        <WandSparkles />
                                        Format
                                    </Button>
                                    <Button type="submit" size="sm" disabled={running || !sql.trim()}>
                                        {running ? <Loader2 className="animate-spin" /> : <Play />}
                                        {running ? "Running" : "Run"}
                                    </Button>
                                </div>
                            </div>
                        </form>
                        <QueryResult outcome={outcome} startedAt={startedAt} />
                    </div>
                )}
            </div>
        </SectionCard>
    )
}

function SidebarItem({ icon, current, onClick, mono = true, children }: { icon: ReactNode; current: boolean; onClick: () => void; mono?: boolean; children: ReactNode }) {
    return (
        <button
            type="button"
            aria-current={current || undefined}
            onClick={onClick}
            className={cn(
                "flex items-center gap-2 rounded-md px-2 py-1.5 text-left text-[12px] text-muted-foreground hover:bg-muted hover:text-foreground aria-current:bg-muted aria-current:text-foreground [&_svg]:size-3.5 [&_svg]:shrink-0",
                mono ? "font-mono" : "font-medium"
            )}
        >
            {icon}
            {children}
        </button>
    )
}

/** Keeps its frame while a query runs: the last rows dim under a progress bar, or a table-shaped skeleton on the first run. */
function QueryResult({ outcome, startedAt }: { outcome: Outcome | null; startedAt: number | null }) {
    const elapsed = useElapsed(startedAt)
    const busy = startedAt !== null && elapsed >= runningDelayMs
    const status = busy ? <RunningStatus elapsed={elapsed} /> : null
    if (busy && outcome?.kind !== "rows") return <TableSkeleton status={status} />
    if (!outcome) return <EmptyState icon={<TerminalSquare />} title="Run a query" description="Run the query above, pick a table, or write any read-only SQL." />
    if (outcome.kind === "error")
        return (
            <div role="alert" className="flex items-start gap-2 rounded-lg border border-destructive/30 bg-destructive/5 px-3 py-2.5 text-[13px] text-destructive">
                <AlertCircle className="mt-0.5 size-4 shrink-0" aria-hidden />
                {outcome.message}
            </div>
        )
    const { rows, tookMs } = outcome
    const count = rows.truncated ? `Showing the first ${rows.rows.length.toLocaleString()} rows` : `${rows.rows.length.toLocaleString()} ${rows.rows.length === 1 ? "row" : "rows"}`
    return (
        <div className="relative overflow-hidden rounded-lg border" aria-busy={busy || undefined}>
            {busy && <ProgressBar />}
            <div className={cn("max-h-[420px] overflow-auto transition-opacity", busy && "opacity-60")}>
                <table className="w-full text-left font-mono text-[12px]">
                    <thead className="sticky top-0 bg-muted">
                        <tr>
                            {rows.columns.map((column, index) => (
                                <th key={index} className="px-3 py-2 font-medium whitespace-nowrap">
                                    {column}
                                </th>
                            ))}
                        </tr>
                    </thead>
                    <tbody>
                        {rows.rows.map((row, index) => (
                            <tr key={index} className="border-t">
                                {row.map((cell, column) => (
                                    <td key={column} className={cn("max-w-80 truncate px-3 py-1.5", cell === null && "text-muted-foreground")} title={display(cell)}>
                                        {display(cell)}
                                    </td>
                                ))}
                            </tr>
                        ))}
                    </tbody>
                </table>
                {rows.rows.length === 0 && (
                    <p className="flex items-center justify-center gap-2 border-t px-3 py-8 font-sans text-[13px] text-muted-foreground">
                        <TableProperties className="size-4" aria-hidden />
                        {rows.columns.length ? "No rows returned." : "The statement ran and returned no rows."}
                    </p>
                )}
            </div>
            <p className="flex items-center justify-between border-t bg-muted/40 px-3 py-1.5 text-xs text-muted-foreground tabular-nums">
                {status ?? (
                    <>
                        <span>{count}</span>
                        <span>{formatDuration(tookMs)}</span>
                    </>
                )}
            </p>
        </div>
    )
}

function TableSkeleton({ status }: { status: ReactNode }) {
    return (
        <div className="relative overflow-hidden rounded-lg border" aria-busy>
            <ProgressBar />
            <div className="flex gap-6 bg-muted px-3 py-2.5">
                {[16, 24, 40].map(width => (
                    <Skeleton key={width} className="h-3.5 bg-foreground/10" style={{ width: `${width * 2}px` }} />
                ))}
            </div>
            {[0, 1, 2, 3, 4].map(row => (
                <div key={row} className="flex gap-6 border-t px-3 py-2">
                    {[16, 24, 56 - row * 6].map((width, column) => (
                        <Skeleton key={column} className="h-3.5" style={{ width: `${width * 2}px` }} />
                    ))}
                </div>
            ))}
            <p className="flex items-center justify-between border-t bg-muted/40 px-3 py-1.5 text-xs text-muted-foreground tabular-nums">{status}</p>
        </div>
    )
}

function RunningStatus({ elapsed }: { elapsed: number }) {
    return (
        <>
            <span className="flex items-center gap-1.5">
                <Loader2 className="size-3 animate-spin" aria-hidden />
                Running…
            </span>
            {elapsed >= 1000 && <span>{(elapsed / 1000).toFixed(1)} s</span>}
        </>
    )
}

function ProgressBar() {
    return (
        <div className="absolute inset-x-0 top-0 z-10 h-0.5 overflow-hidden" role="progressbar" aria-label="Running query">
            <div className="h-full w-1/3 animate-indeterminate bg-primary" />
        </div>
    )
}

/** Milliseconds since `startedAt`, ticking while it is set. */
function useElapsed(startedAt: number | null): number {
    const [now, setNow] = useState(() => performance.now())
    useEffect(() => {
        if (startedAt === null) return
        setNow(performance.now())
        const timer = window.setInterval(() => setNow(performance.now()), 100)
        return () => window.clearInterval(timer)
    }, [startedAt])
    return startedAt === null ? 0 : now - startedAt
}

function formatDuration(ms: number): string {
    return ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(1)} s`
}

function EmptyState({ icon, title, description }: { icon: ReactNode; title: string; description: string }) {
    return (
        <div className="flex flex-col items-center justify-center gap-1.5 rounded-lg border border-dashed px-6 py-10 text-center">
            <span className="mb-1 text-muted-foreground [&_svg]:size-5" aria-hidden>
                {icon}
            </span>
            <p className="text-[13px] font-medium">{title}</p>
            <p className="max-w-sm text-[13px] text-muted-foreground">{description}</p>
        </div>
    )
}

function tableQuery(table: string): string {
    return `SELECT * FROM "${table.replaceAll('"', '""')}" LIMIT 100`
}

/** The table a `SELECT * FROM "name"` from the table list reads, to highlight it. */
function tableIn(sql: string): string | undefined {
    return /^SELECT \* FROM "((?:[^"]|"")+)" LIMIT 100$/u.exec(sql)?.[1]?.replaceAll('""', '"')
}

function display(cell: unknown): string {
    if (cell === null) return "NULL"
    return typeof cell === "string" ? cell : JSON.stringify(cell)
}

/** Splits (name, type, column) rows into the sidebar's tables and the editor's completion schema. */
function readSchema(listed: DataRows): { tables: string[]; schema: SqlSchema } {
    // Table names such as `constructor` must not resolve to inherited properties.
    const schema: SqlSchema = Object.create(null)
    const tables = new Set<string>()
    for (const [name, type, column] of listed.rows) {
        if (name === fieldsTable) continue
        ;(schema[String(name)] ??= []).push(String(column))
        if (type === "table") tables.add(String(name))
    }
    return { tables: [...tables], schema }
}

function message(error: unknown): string {
    return (error instanceof Error ? error.message : String(error)).split("\n")[0]!
}
