//-----------------------------------------------------------------------
// <copyright company="Microsoft Corporation">
//        Copyright (c) Microsoft Corporation.  All rights reserved.
//        Licensed under the MIT license. See LICENSE file in the project root for full license information.
// </copyright>
//-----------------------------------------------------------------------

import "@testing-library/jest-dom";

const storage = new Map<string, string>();
const localStorageShim: Storage = {
    get length() {
        return storage.size;
    },
    clear: () => storage.clear(),
    getItem: (key) => storage.get(key) ?? null,
    key: (index) => Array.from(storage.keys())[index] ?? null,
    removeItem: (key) => storage.delete(key),
    setItem: (key, value) => storage.set(key, String(value)),
};

Object.defineProperty(window, "localStorage", { configurable: true, value: localStorageShim });
Object.defineProperty(globalThis, "localStorage", { configurable: true, value: localStorageShim });
