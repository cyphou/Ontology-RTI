//-----------------------------------------------------------------------
// <copyright company="Microsoft Corporation">
//        Copyright (c) Microsoft Corporation.  All rights reserved.
//        Licensed under the MIT license. See LICENSE file in the project root for full license information.
// </copyright>
//-----------------------------------------------------------------------

/// <reference types="vitest/jsdom" />

import "@testing-library/jest-dom";

// Node's native Web Storage can shadow jsdom's browser storage in Vitest.
Object.defineProperty(window, "localStorage", { configurable: true, value: jsdom.window.localStorage });
