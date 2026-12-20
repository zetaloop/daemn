import { addAbortListener } from "node:events";
import { Duplex } from "node:stream";
import native from "./binding.cjs";

export const currentUser = native.currentUser;

export interface Options {
  signal?: AbortSignal;
}

async function cancellable<T>(
  { signal }: Options,
  run: (cancel?: native.Cancellation) => Promise<T>,
): Promise<T> {
  if (!signal) return run();
  signal.throwIfAborted();
  const cancel = new native.Cancellation();
  using _subscription = addAbortListener(signal, () => cancel.cancel());
  try {
    return await run(cancel);
  } catch (error) {
    signal.throwIfAborted();
    throw error;
  }
}

/** `end()` closes both directions after pending writes finish. `destroy()` interrupts pending I/O. */
class Stream extends Duplex {
  #connection: native.Connection;

  constructor(connection: native.Connection) {
    super({ allowHalfOpen: false });
    this.#connection = connection;
  }

  peerPid(): number {
    return this.#connection.peerPid();
  }

  /** The peer's UID or SID at connection time. On Windows, only the server can query it. */
  peerUser(): string {
    return this.#connection.peerUser();
  }

  override _read(size: number) {
    this.#connection.read(size).then(
      (data) => {
        if (!this.writableFinished) this.push(data.length ? data : null);
      },
      (error) => this.destroy(error),
    );
  }

  override _write(data: Buffer, _: BufferEncoding, done: (error?: Error | null) => void) {
    this.#connection.write(data).then(() => done(), done);
  }

  override _final(done: (error?: Error | null) => void) {
    this.#connection.shutdown().then(() => {
      this.push(null);
      this.read(0);
      done();
    }, done);
  }

  override _destroy(error: Error | null, done: (error: Error | null) => void) {
    try {
      this.#connection.abort();
    } catch (cause) {
      error ??= cause as Error;
    }
    done(error);
  }
}

export type { Stream };

export async function connect(name: string, options: Options = {}): Promise<Stream> {
  return new Stream(await cancellable(options, (cancel) => native.connect(name, cancel)));
}

export class Listener {
  #listener: native.Listener;

  constructor(name: string) {
    this.#listener = new native.Listener(name);
  }

  async accept(options: Options = {}): Promise<Stream | null> {
    const connection = await cancellable(options, (cancel) => this.#listener.accept(cancel));
    return connection && new Stream(connection);
  }

  async *[Symbol.asyncIterator]() {
    for (;;) {
      const stream = await this.accept();
      if (!stream) return;
      yield stream;
    }
  }

  /** Ends iteration. Pending `accept()` calls resolve to `null` and existing streams stay open. */
  close() {
    this.#listener.close();
  }

  [Symbol.dispose]() {
    this.close();
  }
}

export function listen(name: string): Listener {
  return new Listener(name);
}

export type Process = native.Process;
export type Stdio = "inherit" | "ignore" | number;

export interface DaemonOptions {
  cwd?: string;
  /** Replaces the inherited environment. */
  env?: Record<string, string>;
  stdin?: Stdio;
  stdout?: Stdio;
  stderr?: Stdio;
}

/** Standard input, output and error default to `"ignore"`. */
export class Daemon {
  constructor(
    readonly program: string,
    readonly args: readonly string[] = [],
    readonly options: DaemonOptions = {},
  ) {}

  /** Copies redirected file descriptors before returning the promise. */
  async spawn(): Promise<Process> {
    return native.spawn(command(this));
  }
}

function command(input: Daemon | readonly string[]): native.Command {
  if (input instanceof Daemon) {
    return { ...input.options, program: input.program, args: [...input.args] };
  }
  if (!input.length) throw new TypeError("Expected a program name");
  const [program, ...args] = input;
  return { program, args };
}

/** Concurrent callers share one startup attempt. A daemon that has already started keeps running if the signal aborts. */
export async function activate(
  name: string,
  daemon: Daemon | readonly string[],
  options: Options = {},
): Promise<Stream> {
  return new Stream(
    await cancellable(options, (cancel) => native.activate(name, command(daemon), cancel)),
  );
}

/** Only the client starting the service runs `onMissing`. Other clients open their own connections. */
export async function activateWith(
  name: string,
  onMissing: (options: Options) => Stream | Promise<Stream>,
  options: Options = {},
): Promise<Stream> {
  const result = await cancellable(options, (cancel) => native.coordinate(name, cancel));
  if (result instanceof native.Connection) return new Stream(result);
  try {
    options.signal?.throwIfAborted();
    return await onMissing(options);
  } finally {
    result.release();
  }
}

/** Waits for a service started by the caller, checking for early process exit between attempts. */
export async function waitForService(
  name: string,
  process: Process,
  options: Options = {},
): Promise<Stream> {
  return new Stream(
    await cancellable(options, (cancel) => native.waitForService(name, process, cancel)),
  );
}
