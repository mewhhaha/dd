const readFastFromHandle = (readHandle, key) => {
  const fast = op_memory_read_get_fast(readHandle, key);
  if (fast[0] === "T") {
    return StringPrototypeSlice(fast, 1);
  }
  if (fast[0] === "N") {
    return null;
  }
  return decodeMemoryStorageValue(op_memory_read_get(readHandle, key));
};

const runMemoryReadWithHandle = (namespace, memoryKey, readHandle, callback) => {
  let active = true;
  const snapshot = {
    get(key) {
      if (!active) {
        throw new Error("memory snapshot is outside its synchronous callback");
      }
      return readFastFromHandle(readHandle, memoryStorageKey(key));
    },
    list(options = undefined) {
      if (!active) {
        throw new Error("memory snapshot is outside its synchronous callback");
      }
      const prefix = memoryStorageKey(options?.prefix ?? "");
      const limit = memoryListLimit(options);
      return listMemoryEntries(
        op_memory_read_list(readHandle, prefix),
        limit,
        (k) => readFastFromHandle(readHandle, k),
      );
    },
  };
  const current = currentRequestContext();
  const previousScope = current.memoryTxnScope;
  try {
    let value;
    current.memoryTxnScope = new MemoryTxnScope(namespace, memoryKey, snapshot);
    try {
      value = callback(snapshot);
    } finally {
      current.memoryTxnScope = previousScope;
      active = false;
    }
    if (value != null && (typeof value === "object" || typeof value === "function") && typeof value.then === "function") {
      throw new Error("stub.read callback must be synchronous");
    }
    return value;
  } finally {
    active = false;
    op_memory_read_close(readHandle);
  }
};

const commitMemoryTxnAsync = async (entry, batchHandle, leaseHandle, value) => {
  let applyRes;
  try {
    applyRes = await op_memory_batch_apply_and_close(batchHandle, leaseHandle);
  } catch (error) {
    syncFrozenTimeNow();
    throw error;
  }
  setTime(applyRes[3], applyRes[4]);
  if (applyRes[0] === true && applyRes[2] === true) {
    await gateMemoryOutput(entry, async () => undefined);
  }
  return value;
};

class MemoryStub {
  #namespace;
  #memoryKey;
  #id;
  #sockets;
  constructor(namespace, memoryKey) {
    this.#namespace = namespace;
    this.#memoryKey = memoryKey;
    this.#id = null;
    this.#sockets = null;
    this.binding = namespace;
  }
  get id() {
    if (this.#id === null) {
      this.#id = createMemoryId(this.#namespace, this.#memoryKey);
    }
    return this.#id;
  }
  get sockets() {
    if (this.#sockets === null) {
      this.#sockets = createMemoryStubSocketApi(this.#namespace, this.#memoryKey);
    }
    return this.#sockets;
  }
  read(callback) {
    const namespace = this.#namespace;
    const memoryKey = this.#memoryKey;
    if (currentRequestContext().memoryTxnScope) {
      throw new Error("memory reads and atomic transactions cannot be nested");
    }
    if (typeof callback !== "function" || callback.constructor?.name === "AsyncFunction") {
      throw new Error("memory read requires a synchronous callback");
    }
    let cached;
    try {
      cached = op_memory_read_begin_cached(activeRequestContextHandle(), namespace, memoryKey);
    } catch (error) {
      if (isMemoryStorageFailure(error)) {
        const context = copyRequestContext(currentRequestContext());
        return asyncContext.run(context, async () => await failMemoryEntry(ensureMemoryEntry(namespace, memoryKey), error));
      }
      return PromiseReject(error);
    }
    const cachedHandle = cached[0];
    if (cachedHandle > 0) {
      setTime(cached[1], cached[2]);
      try {
        return PromiseResolve(runMemoryReadWithHandle(namespace, memoryKey, cachedHandle, callback));
      } catch (error) {
        return PromiseReject(error);
      }
    }
    const context = copyRequestContext(currentRequestContext());
    return asyncContext.run(context, async () => {
      let readHandle;
      try {
        readHandle = await op_memory_read_begin(
          activeRequestContextHandle(), namespace, memoryKey,
        );
      } catch (error) {
        if (isMemoryStorageFailure(error)) {
          return await failMemoryEntry(ensureMemoryEntry(namespace, memoryKey), error);
        }
        throw error;
      }
      syncFrozenTimeNow();
      return runMemoryReadWithHandle(namespace, memoryKey, readHandle, callback);
    });
  }
  atomic(callback, options = undefined) {
    const namespace = this.#namespace;
    const memoryKey = this.#memoryKey;
    if (currentRequestContext().memoryTxnScope) {
      throw new Error("memory atomic transactions cannot be nested");
    }
    if (typeof callback !== "function" || callback.constructor?.name === "AsyncFunction") {
      throw new Error("memory atomic requires a synchronous callback");
    }
    let idempotencyKey = "";
    if (options !== undefined) {
      idempotencyKey = options.idempotencyKey ?? "";
      if (typeof idempotencyKey !== "string" || idempotencyKey.length > 512) {
        throw new Error("memory atomic idempotencyKey must be a string of at most 512 characters");
      }
      const optionKeys = ObjectKeys(options);
      for (let i = 0; i < optionKeys.length; i++) {
        if (optionKeys[i] !== "idempotencyKey") {
          throw new Error("memory atomic accepts only the idempotencyKey option");
        }
      }
    }
    if (idempotencyKey.length === 0) {
      let cached;
      try {
        cached = op_memory_atomic_begin_cached(activeRequestContextHandle(), namespace, memoryKey);
      } catch (error) {
        return PromiseReject(error);
      }
      const leaseHandle = cached[0];
      if (leaseHandle > 0) {
        const batchHandle = cached[1];
        setTime(cached[2], cached[3]);
        const entry = ensureMemoryEntry(namespace, memoryKey);
        const txn = new MemoryTxn(entry, batchHandle);
        const current = currentRequestContext();
        const prevScope = current.memoryRequestScopeHandle;
        const prevEntry = current.memoryEntry;
        const prevSocket = current.socketRuntimeProvider;
        let handedOff = false;
        try {
          let socketRuntime = null;
          const ensureSocketRuntime = () => {
            if (socketRuntime === null) {
              socketRuntime = createMemorySocketRuntime(entry, true, undefined);
            }
            return socketRuntime;
          };
          const scopedState = createMemoryAtomicState(entry, txn, ensureSocketRuntime);
          current.memoryRequestScopeHandle = leaseHandle;
          current.memoryEntry = entry;
          current.socketRuntimeProvider = ensureSocketRuntime;
          txn.callbackActive = true;
          let value;
          try {
            value = withMemoryTxnScope(
              new MemoryTxnScope(entry.binding, entry.memoryKey, scopedState),
              () => callback(scopedState),
            );
          } finally {
            txn.callbackActive = false;
          }
          if (value != null && (typeof value === "object" || typeof value === "function") && typeof value.then === "function") {
            throw new Error("stub.atomic callback must be synchronous");
          }
          const handle = txn.batchHandle;
          if (!txn.mutated) {
            const fin = op_memory_batch_finish_readonly_sync(handle, leaseHandle);
            if (fin[0] === 1) {
              txn.batchHandle = 0;
              handedOff = true;
              setTime(fin[1], fin[2]);
              return PromiseResolve(value);
            }
          }
          txn.batchHandle = 0;
          handedOff = true;
          return commitMemoryTxnAsync(entry, handle, leaseHandle, value);
        } catch (error) {
          return PromiseReject(error);
        } finally {
          current.memoryRequestScopeHandle = prevScope;
          current.memoryEntry = prevEntry;
          current.socketRuntimeProvider = prevSocket;
          if (!handedOff) {
            closeMemoryTxnBatch(txn);
            op_memory_request_scope_close(leaseHandle);
          }
        }
      }
    }
    const context = copyRequestContext(currentRequestContext());
    return asyncContext.run(context, async () => {
      if (idempotencyKey.length === 0) {
        const beginRes = await op_memory_atomic_begin(
          activeRequestContextHandle(), namespace, memoryKey,
        );
        const leaseHandle = beginRes[0];
        context.memoryRequestScopeHandle = leaseHandle;
        try {
          const entry = ensureMemoryEntry(namespace, memoryKey);
          context.memoryEntry = entry;
          setTime(beginRes[2], beginRes[3]);
          const batchHandle = beginRes[1];
          if (batchHandle === 0) {
            const err = new Error(beginRes[5]);
            if (beginRes[4] === 1) {
              memoryStorageFailures.add(err);
              return await failMemoryEntry(entry, err);
            }
            throw err;
          }
          return await runMemoryTxnWithBatch(entry, callback, 0, batchHandle, leaseHandle);
        } finally {
          if (context.memoryRequestScopeHandle > 0) {
            const h = context.memoryRequestScopeHandle;
            context.memoryRequestScopeHandle = 0;
            op_memory_request_scope_close(h);
          }
        }
      }
      const leaseHandle = await op_memory_lease_acquire(
        activeRequestContextHandle(), namespace, memoryKey,
      );
      context.memoryRequestScopeHandle = leaseHandle;
      let commandHandle = 0;
      try {
        const entry = ensureMemoryEntry(namespace, memoryKey);
        context.memoryEntry = entry;
        const command = await beginMemoryCommand(entry, idempotencyKey);
        commandHandle = command.handle;
        if (command.hit) {
          return decodeMemoryCommandResult(command.value);
        }
        return await executeMemoryTransaction(entry, callback, commandHandle);
      } finally {
        if (commandHandle > 0) {
          closeMemoryCommand(commandHandle);
        }
        op_memory_request_scope_close(leaseHandle);
      }
    });
  }
}

const createMemoryStub = (namespace, memoryKey) => ObjectFreeze(new MemoryStub(namespace, memoryKey));

const memoryIdKey = (id) => {
  if (typeof id === "string") {
    return id;
  }
  if (
    id
    && typeof id === "object"
    && typeof id.__dd_memory_key === "string"
    && typeof id.__dd_memory_binding === "string"
  ) {
    return id.__dd_memory_key;
  }
  return "";
};

const createMemoryNamespace = (bindingName) => ObjectFreeze({
  idFromName(name) {
    const key = StringPrototypeTrim(String(name ?? ""));
    if (!key) {
      throw new Error("memory idFromName requires a non-empty name");
    }
    return createMemoryId(bindingName, key);
  },
  get(id) {
    if (
      id
      && typeof id === "object"
      && "__dd_memory_binding" in id
      && String(id.__dd_memory_binding) !== bindingName
    ) {
      throw new Error(
        `memory id belongs to namespace ${String(id.__dd_memory_binding)}, not ${bindingName}`,
      );
    }
    const memoryKey = StringPrototypeTrim(memoryIdKey(id));
    if (!memoryKey) {
      throw new Error("memory namespace get() requires a valid memory id");
    }
    return createMemoryStub(bindingName, memoryKey);
  },
});
