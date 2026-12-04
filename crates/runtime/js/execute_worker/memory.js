const beginMemoryReadFast = op_memory_read_begin_cached.fast;
const getMemoryReadFast = op_memory_read_get_fast.fast;
const closeMemoryReadFast = op_memory_read_close.fast;

const readFastFromHandle = (readHandle, key) => {
  const rawKey = typeof key === "string" ? key : String(key);
  const value = getMemoryReadFast(readHandle, rawKey);
  if (value !== undefined && value !== false) return value;
  return decodeMemoryStorageValue(op_memory_read_get(readHandle, StringPrototypeToWellFormed(rawKey)));
};

const READ_TXN_SCOPE = ObjectFreeze({ __proto__: null });
const AsyncFunctionCtor = (async () => {}).constructor;
const readViewSelfSlot = Symbol("dd memory read view self");
const readViewHandleSlot = Symbol("dd memory read view handle");
const MEMORY_NAMESPACE_CACHE_LIMIT = 512;
const memoryStubIds = new SafeWeakMap();
const memoryStubSockets = new SafeWeakMap();

function MemoryReadView(readHandle) {
  this[readViewSelfSlot] = this;
  this[readViewHandleSlot] = readHandle;
  this.get = memoryReadViewGet;
  this.list = memoryReadViewList;
}

function memoryReadViewGet(key) {
  if (
    this === null
    || (typeof this !== "object" && typeof this !== "function")
    || this[readViewSelfSlot] !== this
  ) {
    throw new TypeError("Illegal invocation");
  }
  const handle = this[readViewHandleSlot];
  if (handle === 0) {
    throw new Error("memory snapshot is outside its synchronous callback");
  }
  return readFastFromHandle(handle, key);
}

function memoryReadViewList(options = undefined) {
  if (
    this === null
    || (typeof this !== "object" && typeof this !== "function")
    || this[readViewSelfSlot] !== this
  ) {
    throw new TypeError("Illegal invocation");
  }
  const handle = this[readViewHandleSlot];
  if (handle === 0) {
    throw new Error("memory snapshot is outside its synchronous callback");
  }
  const prefix = memoryStorageKey(options?.prefix ?? "");
  const limit = memoryListLimit(options);
  return listMemoryEntries(op_memory_read_list(handle, prefix), limit, (key) => readFastFromHandle(handle, key));
}

const runMemoryReadWithHandle = (current, readHandle, callback) => {
  const snapshot = new MemoryReadView(readHandle);
  const previousScope = current.memoryTxnScope;
  try {
    let value;
    current.memoryTxnScope = READ_TXN_SCOPE;
    try {
      value = callback(snapshot);
    } finally {
      current.memoryTxnScope = previousScope;
      snapshot[readViewHandleSlot] = 0;
    }
    if (value != null && (typeof value === "object" || typeof value === "function") && typeof value.then === "function") {
      throw new Error("stub.read callback must be synchronous");
    }
    return value;
  } finally {
    if (closeMemoryReadFast(readHandle) < 0) op_memory_read_close(readHandle);
  }
};

const commitMemoryTxnAsync = async (entry, batchHandle, leaseHandle, value) => {
  let applyRes;
  try {
    applyRes = await op_memory_batch_apply_and_close(batchHandle, leaseHandle);
  } catch (error) {
    syncFrozenTime();
    throw error;
  }
  setTime(applyRes[3], applyRes[4]);
  if (applyRes[0] === true && applyRes[2] === true) {
    await gateMemoryOutput(entry, async () => undefined);
  }
  return value;
};

const memoryStubSelfSlot = Symbol("dd memory stub self");
const memoryStubNamespaceSlot = Symbol("dd memory stub namespace");
const memoryStubKeySlot = Symbol("dd memory stub key");

const assertMemoryStub = (self) => {
  if (
    self === null
    || (typeof self !== "object" && typeof self !== "function")
    || self[memoryStubSelfSlot] !== self
  ) {
    throw new TypeError("Illegal invocation");
  }
};

class MemoryStub {
  constructor(namespace, memoryKey) {
    this[memoryStubSelfSlot] = this;
    this[memoryStubNamespaceSlot] = namespace;
    this[memoryStubKeySlot] = memoryKey;
    this.binding = namespace;
  }
  get id() {
    assertMemoryStub(this);
    let id = memoryStubIds.get(this);
    if (id === undefined) {
      id = createMemoryId(this[memoryStubNamespaceSlot], this[memoryStubKeySlot]);
      memoryStubIds.set(this, id);
    }
    return id;
  }
  get sockets() {
    assertMemoryStub(this);
    let sockets = memoryStubSockets.get(this);
    if (sockets === undefined) {
      sockets = createMemoryStubSocketApi(this[memoryStubNamespaceSlot], this[memoryStubKeySlot]);
      memoryStubSockets.set(this, sockets);
    }
    return sockets;
  }
  read(callback) {
    assertMemoryStub(this);
    const namespace = this[memoryStubNamespaceSlot];
    const memoryKey = this[memoryStubKeySlot];
    const current = currentRequestContext();
    if (current.memoryTxnScope) {
      throw new Error("memory reads and atomic transactions cannot be nested");
    }
    if (typeof callback !== "function" || callback.constructor === AsyncFunctionCtor) {
      throw new Error("memory read requires a synchronous callback");
    }
    let cachedHandle;
    const contextHandle = activeRequestContextHandle(current);
    try {
      cachedHandle = beginMemoryReadFast(contextHandle, namespace, memoryKey);
      if (cachedHandle < 0) {
        const cached = op_memory_read_begin_cached(contextHandle, namespace, memoryKey);
        cachedHandle = cached[0];
        if (cachedHandle > 0) setTime(cached[1], cached[2]);
      } else if (cachedHandle > 0) {
        markFrozenClockPending();
      }
    } catch (error) {
      if (isMemoryStorageFailure(error)) {
        const context = copyRequestContext(current);
        return asyncContext.run(context, async () => await failMemoryEntry(ensureMemoryEntry(namespace, memoryKey), error));
      }
      return PromiseReject(error);
    }
    if (cachedHandle > 0) {
      try {
        return PromiseResolve(runMemoryReadWithHandle(current, cachedHandle, callback));
      } catch (error) {
        return PromiseReject(error);
      }
    }
    const context = copyRequestContext(current);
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
      syncFrozenTime();
      return runMemoryReadWithHandle(context, readHandle, callback);
    });
  }
  atomic(callback, options = undefined) {
    assertMemoryStub(this);
    const namespace = this[memoryStubNamespaceSlot];
    const memoryKey = this[memoryStubKeySlot];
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

const createMemoryNamespace = (bindingName) => {
  const idCache = new SafeMap();
  const stubCache = new SafeMap();
  const getOrCreateStub = (memoryKey) => {
    let stub = stubCache.get(memoryKey);
    if (stub === undefined) {
      stub = createMemoryStub(bindingName, memoryKey);
      if (stubCache.size >= MEMORY_NAMESPACE_CACHE_LIMIT) {
        stubCache.clear();
      }
      stubCache.set(memoryKey, stub);
    }
    return stub;
  };
  return ObjectFreeze({
    idFromName(name) {
      if (typeof name === "string") {
        const cached = idCache.get(name);
        if (cached !== undefined) {
          return cached;
        }
      }
      const key = StringPrototypeTrim(typeof name === "string" ? name : String(name ?? ""));
      if (!key) {
        throw new Error("memory idFromName requires a non-empty name");
      }
      let id = idCache.get(key);
      if (id === undefined) {
        id = createMemoryId(bindingName, key);
        if (idCache.size >= MEMORY_NAMESPACE_CACHE_LIMIT) {
          idCache.clear();
        }
        idCache.set(key, id);
      }
      return id;
    },
    get(id) {
      if (id && typeof id === "object") {
        const state = id[memoryIdSlot];
        if (state !== undefined && state.owner === id) {
          if (state.binding !== bindingName) {
            throw new Error(
              `memory id belongs to namespace ${state.binding}, not ${bindingName}`,
            );
          }
          let stub = state.stub;
          if (stub === null) {
            stub = getOrCreateStub(state.key);
            state.stub = stub;
          }
          return stub;
        }
        if ("__dd_memory_binding" in id) {
          const binding = id.__dd_memory_binding;
          if ((typeof binding === "string" ? binding : String(binding)) !== bindingName) {
            throw new Error(
              `memory id belongs to namespace ${String(id.__dd_memory_binding)}, not ${bindingName}`,
            );
          }
        }
      }
      const memoryKey = StringPrototypeTrim(memoryIdKey(id));
      if (!memoryKey) {
        throw new Error("memory namespace get() requires a valid memory id");
      }
      return getOrCreateStub(memoryKey);
    },
  });
};
