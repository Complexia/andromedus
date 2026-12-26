/** AsyncStorage implements this interface directly. All values are JSON strings. */
export interface AsyncOfflineStorage {
  getItem(key: string): Promise<string | null>;
  setItem(key: string, value: string): Promise<void>;
  removeItem(key: string): Promise<void>;
  getAllKeys(): Promise<readonly string[]>;
}

/** Lazy so constructing the adapter during server rendering never touches browser APIs. */
export function createIndexedDBStorage(name = "andromedus-offline"): AsyncOfflineStorage {
  let pending: Promise<IDBDatabase> | undefined;
  function open() {
    return pending ??= new Promise<IDBDatabase>((resolve, reject) => {
      const request = indexedDB.open(name, 1);
      request.onupgradeneeded = () => request.result.createObjectStore("entries");
      request.onerror = () => reject(request.error);
      request.onsuccess = () => {
        const db = request.result;
        db.onversionchange = () => { db.close(); pending = undefined; };
        db.onclose = () => { pending = undefined; };
        resolve(db);
      };
    }).catch(error => { pending = undefined; throw error; });
  }
  async function run<T>(mode: IDBTransactionMode, operation: (store: IDBObjectStore) => IDBRequest<T>) {
    const db = await open();
    return new Promise<T>((resolve, reject) => {
      const tx = db.transaction("entries", mode);
      const request = operation(tx.objectStore("entries"));
      tx.oncomplete = () => resolve(request.result);
      tx.onabort = () => reject(tx.error ?? new Error("Storage transaction aborted"));
    });
  }
  return {
    getItem: async key => (await run("readonly", store => store.get(key))) ?? null,
    setItem: async (key, value) => { await run("readwrite", store => store.put(value, key)); },
    removeItem: async key => { await run("readwrite", store => store.delete(key)); },
    getAllKeys: async () => (await run("readonly", store => store.getAllKeys())).map(String),
  };
}
