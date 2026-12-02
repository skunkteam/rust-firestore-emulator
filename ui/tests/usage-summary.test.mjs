// @ts-check
import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, test } from "node:test";
import {
  DomElement,
  deferred,
  findClickHandler,
  findElementByClass,
  flattenText,
  harness,
  installFakeTimers,
  jsonResponse,
  nextTick,
  renderTemplateMarkup,
  resetHarness,
} from "./helpers/dom-harness.mjs";
import * as api from "../api.js";
import * as stateMod from "../state.js";

/**
 * @typedef {{
 *   tagName: string,
 *   href: string,
 *   download: string,
 *   style: Record<string, string>,
 *   clicked: boolean,
 *   click: () => void,
 *   remove: () => void,
 * }} MockAnchorElement
 */

const topbarEl = new DomElement("HEADER");
const workspaceEl = new DomElement("MAIN");
const modalRootEl = new DomElement("DIV");
const toastRootEl = new DomElement("DIV");

harness.getElementById = (id) =>
  id === "topbar"
    ? topbarEl
    : id === "workspace"
      ? workspaceEl
      : id === "modal-root"
        ? modalRootEl
        : id === "toast-root"
          ? toastRootEl
          : null;
harness.fetchImpl = async (url) => {
  if (url === "/emulator/v1") return jsonResponse([]);
  return jsonResponse({});
};

const app = await import("../app.js");
await nextTick();

const docObj = /** @type {Record<string, unknown>} */ (
  /** @type {unknown} */ (globalThis.document)
);
const urlObj = /** @type {Record<string, unknown>} */ (
  /** @type {unknown} */ (URL)
);
const hasOwnBody = Object.prototype.hasOwnProperty.call(docObj, "body");
const origDocBody = docObj.body;
const origDocCreateElement = /** @type {(tag: string) => unknown} */ (
  docObj.createElement
);
const hasOwnCreateObjectURL = Object.prototype.hasOwnProperty.call(
  urlObj,
  "createObjectURL"
);
const origCreateObjectURL = urlObj.createObjectURL;
const hasOwnRevokeObjectURL = Object.prototype.hasOwnProperty.call(
  urlObj,
  "revokeObjectURL"
);
const origRevokeObjectURL = urlObj.revokeObjectURL;

let nextObjectUrlSeq = 0;
/** @type {Array<{ url: string, blob: unknown }>} */
let createdObjectUrls = [];
/** @type {string[]} */
let revokedObjectUrls = [];
/** @type {MockAnchorElement[]} */
let createdAnchors = [];
/** @type {unknown[]} */
let appendedAnchors = [];
/** @type {MockAnchorElement[]} */
let removedAnchors = [];
/** @type {{ appendChild: (el: unknown) => unknown }} */
let mockDocBody;

/**
 * Builds a mock Fetch Response supporting `.blob()`, `.text()`, and `.json()`.
 * @param {string | Uint8Array} body
 * @param {number} [status]
 * @param {Record<string, string>} [headers]
 */
function blobResponse(body, status = 200, headers = {}) {
  const raw =
    typeof body === "string"
      ? new TextEncoder().encode(body)
      : body instanceof Uint8Array
        ? body
        : new Uint8Array(body);
  const bytes = new Uint8Array(raw.byteLength);
  bytes.set(raw);
  const blob = new Blob([bytes], { type: "application/json" });
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: {
      /** @param {string} k */
      get(k) {
        const target = k.toLowerCase();
        for (const [hk, hv] of Object.entries(headers)) {
          if (hk.toLowerCase() === target) return hv;
        }
        return null;
      },
    },
    async blob() {
      return blob;
    },
    async text() {
      return new TextDecoder().decode(bytes);
    },
    async json() {
      return JSON.parse(new TextDecoder().decode(bytes));
    },
  };
}

/**
 * Finds the first `<button>` in `node` whose text contains `labelText` and returns disabled state.
 * @param {unknown} node
 * @param {string} labelText
 * @returns {{ disabled: boolean, attrs: string, text: string } | null}
 */
function findButtonMeta(node, labelText) {
  const markup = renderTemplateMarkup(node);
  const re = /<button\b([^>]*)>([\s\S]*?)<\/button>/g;
  let match;
  while ((match = re.exec(markup)) !== null) {
    const attrs = match[1];
    const text = match[2]
      .replace(/<[^>]+>/g, " ")
      .replace(/\s+/g, " ")
      .trim();
    if (text.includes(labelText)) {
      return {
        disabled: /\bdisabled(?:\s*=|\b)/.test(attrs),
        attrs,
        text,
      };
    }
  }
  return null;
}

/**
 * Extracts normalized plain visible text from a lit-html TemplateResult.
 * @param {unknown} node
 * @returns {string}
 */
function visibleText(node) {
  return flattenText(node)
    .replace(/<[^>]+>/g, "")
    .replace(/\s+/g, " ")
    .trim();
}

/**
 * Reads `app.state.modal` without TS control-flow narrowing across callbacks.
 * @returns {import('../state.js').AppState['modal']}
 */
function currentModal() {
  return app.state.modal;
}

/**
 * Installs per-test anchor/body/objectURL mocks and restores `harness.getElementById`.
 */
function installUsageBrowserMocks() {
  nextObjectUrlSeq = 0;
  createdObjectUrls = [];
  revokedObjectUrls = [];
  createdAnchors = [];
  appendedAnchors = [];
  removedAnchors = [];

  harness.getElementById = (id) =>
    id === "topbar"
      ? topbarEl
      : id === "workspace"
        ? workspaceEl
        : id === "modal-root"
          ? modalRootEl
          : id === "toast-root"
            ? toastRootEl
            : null;
  docObj.getElementById = (/** @type {string} */ id) =>
    harness.getElementById(id);

  mockDocBody = {
    appendChild(el) {
      appendedAnchors.push(el);
      return el;
    },
  };
  docObj.body = mockDocBody;

  docObj.createElement = (/** @type {string} */ tag) => {
    if (String(tag).toLowerCase() === "a") {
      /** @type {MockAnchorElement} */
      const anchor = {
        tagName: "A",
        href: "",
        download: "",
        style: {},
        clicked: false,
        click() {
          this.clicked = true;
        },
        remove() {
          removedAnchors.push(this);
        },
      };
      createdAnchors.push(anchor);
      return anchor;
    }
    return origDocCreateElement(tag);
  };

  urlObj.createObjectURL = (/** @type {unknown} */ blob) => {
    const url = `blob:mock/${++nextObjectUrlSeq}`;
    createdObjectUrls.push({ url, blob });
    return url;
  };
  urlObj.revokeObjectURL = (/** @type {unknown} */ url) => {
    revokedObjectUrls.push(String(url));
  };
}

/**
 * Restores browser globals mutated by usage summary tests.
 */
function restoreUsageBrowserMocks() {
  docObj.createElement = origDocCreateElement;
  if (hasOwnBody) docObj.body = origDocBody;
  else delete docObj.body;

  if (hasOwnCreateObjectURL) urlObj.createObjectURL = origCreateObjectURL;
  else delete urlObj.createObjectURL;

  if (hasOwnRevokeObjectURL) urlObj.revokeObjectURL = origRevokeObjectURL;
  else delete urlObj.revokeObjectURL;
}

describe("Live Usage Summary API, topbar button, and abortable modal", () => {
  beforeEach(async () => {
    await resetHarness(app, stateMod);
    installUsageBrowserMocks();
  });

  afterEach(async () => {
    restoreUsageBrowserMocks();
    await resetHarness(app, stateMod);
  });

  test("usage_summary_api_contract_and_filename_parsing", async () => {
    /** @type {Array<{ url: string, init: RequestInit }>} */
    const calls = [];
    /** @type {() => unknown} */
    let nextResponse = () => jsonResponse({});

    harness.fetchImpl = async (url, init) => {
      calls.push({ url, init: init ?? {} });
      return nextResponse();
    };

    /** @type {Array<[string | null, string]>} */
    const filenameCases = [
      [
        'inline; filename="firestore-emulator-usage-summary-20261130T154512Z.json"',
        "firestore-emulator-usage-summary-20261130T154512Z.json",
      ],
      ["inline; filename=unquoted-summary.json; size=42", "unquoted-summary.json"],
      ['inline; filename="../../nested/dir/custom.json"', "custom.json"],
      ['inline; filename="C:\\fakepath\\win.json"', "win.json"],
      ['inline; filename="."', "firestore-emulator-usage-summary.json"],
      ['inline; filename=".."', "firestore-emulator-usage-summary.json"],
      ['inline; filename=""', "firestore-emulator-usage-summary.json"],
      [null, "firestore-emulator-usage-summary.json"],
    ];

    for (const [header, expectedFilename] of filenameCases) {
      /** @type {Record<string, string>} */
      const headers = header ? { "Content-Disposition": header } : {};
      nextResponse = () =>
        blobResponse('{"metadata":{"schemaVersion":1}}', 200, headers);
      const res = await api.exportUsageSummary();
      assert.equal(calls.at(-1)?.url, "/emulator/v1/usage-summary");
      assert.equal(calls.at(-1)?.init.signal, undefined);
      assert.equal(res.filename, expectedFilename);
      assert.ok(res.blob.size > 0);
    }

    // ExportSnapshot still defaults to .fsemu when header is missing.
    nextResponse = () => blobResponse(new Uint8Array([1, 2]), 200, {});
    const snapRes = await api.exportSnapshot();
    assert.equal(calls.at(-1)?.url, "/emulator/v1/export");
    assert.equal(calls.at(-1)?.init.signal, undefined);
    assert.equal(snapRes.filename, "firestore-emulator-snapshot.fsemu");

    // Repeatable ?database= parameters + AbortSignal forwarding.
    const ac = new AbortController();
    nextResponse = () =>
      blobResponse('{"metadata":{"schemaVersion":1}}', 200, {
        "Content-Disposition":
          'inline; filename="p1-_default_-usage-summary-20261130T154512Z.json"',
      });
    const scoped = await api.exportUsageSummary(
      [
        "projects/p1/databases/(default)/documents",
        "projects/p2/databases/db2/documents",
      ],
      { signal: ac.signal }
    );
    assert.equal(
      scoped.filename,
      "p1-_default_-usage-summary-20261130T154512Z.json"
    );
    const lastCall = calls.at(-1);
    assert.equal(lastCall?.init.signal, ac.signal);
    const parsedUrl = new URL(lastCall?.url ?? "", "http://localhost");
    assert.equal(parsedUrl.pathname, "/emulator/v1/usage-summary");
    assert.deepEqual(parsedUrl.searchParams.getAll("database"), [
      "projects/p1/databases/(default)/documents",
      "projects/p2/databases/db2/documents",
    ]);

    // RestError 409/404 and raw HTTP 502 error propagation.
    nextResponse = () =>
      jsonResponse(
        {
          error: {
            code: 409,
            status: "ABORTED",
            message: "A usage summary scan is already in progress",
          },
        },
        409
      );
    await assert.rejects(
      () => api.exportUsageSummary(),
      (err) =>
        err instanceof api.ApiError &&
        err.code === 409 &&
        err.status === "ABORTED" &&
        err.message === "A usage summary scan is already in progress"
    );

    nextResponse = () =>
      jsonResponse(
        {
          error: {
            code: 404,
            status: "NOT_FOUND",
            message: "database not found: projects/missing/databases/d/documents",
          },
        },
        404
      );
    await assert.rejects(
      () =>
        api.exportUsageSummary(["projects/missing/databases/d/documents"]),
      (err) =>
        err instanceof api.ApiError &&
        err.code === 404 &&
        err.status === "NOT_FOUND" &&
        err.message === "database not found: projects/missing/databases/d/documents"
    );

    nextResponse = () => blobResponse("bad gateway", 502);
    await assert.rejects(
      () => api.exportUsageSummary(),
      (err) =>
        err instanceof api.ApiError &&
        err.code === 502 &&
        err.status === "HTTP_ERROR" &&
        err.message === "bad gateway"
    );
  });

  test("usage_summary_topbar_visibility_a11y_autofocus_and_notice", async () => {
    harness.fetchImpl = async (url) => {
      if (url === "/emulator/v1") return jsonResponse([]);
      throw new Error(`unexpected url: ${url}`);
    };
    await app.init();

    // 1. Zero databases: Usage button renders even while Export is hidden.
    app.state.databases = [];
    app.state.activeProjectId = null;
    app.state.activeDatabaseId = null;

    const topbarEmpty = app.renderTopbar();
    const emptyMarkup = renderTemplateMarkup(topbarEmpty);
    assert.equal(findClickHandler(topbarEmpty, "Export"), null);
    const usageBtnEmpty = findClickHandler(topbarEmpty, "Usage");
    assert.ok(usageBtnEmpty, "Usage button must render when 0 databases exist");
    assert.ok(
      emptyMarkup.includes('title="Download live usage summary (JSON)"')
    );

    // 2. Clicking Usage opens usage_summary modal with WAI-ARIA, autofocus on All Databases, and notice.
    usageBtnEmpty();
    const mNoDb = currentModal();
    assert.deepEqual(mNoDb, {
      kind: "usage_summary",
      busy: false,
      busyScope: null,
      error: null,
      abortController: null,
    });

    const modalNoDbTpl = app.renderModal();
    const modalNoDbMarkup = renderTemplateMarkup(modalNoDbTpl);
    assert.ok(modalNoDbMarkup.includes('role="dialog"'));
    assert.ok(modalNoDbMarkup.includes('aria-modal="true"'));
    assert.ok(
      modalNoDbMarkup.includes('aria-labelledby="modal-title-usage-summary"')
    );
    assert.ok(
      modalNoDbMarkup.includes(
        '<h2 id="modal-title-usage-summary" class="modal-title">Live Usage Summary</h2>'
      )
    );
    assert.ok(modalNoDbMarkup.includes('aria-label="Close dialog"'));
    assert.equal(
      modalNoDbMarkup.includes('aria-label="Close dialog" disabled'),
      false
    );
    assert.equal(/<label(?![^>]*\bfor=)/.test(modalNoDbMarkup), false);

    const noticeText = visibleText(modalNoDbTpl);
    assert.ok(noticeText.includes("RootRef"));
    assert.ok(noticeText.includes("{doc}"));
    assert.ok(noticeText.includes("MVCC"));
    assert.ok(noticeText.includes("payload"));
    assert.ok(noticeText.includes("gRPC"));
    assert.ok(noticeText.includes("document IDs"));
    assert.ok(noticeText.includes("field values"));
    assert.ok(noticeText.includes("ContentionEvent"));
    assert.ok(noticeText.includes("out-of-band"));
    assert.ok(noticeText.includes("cumulativeSinceBoot"));

    const curBtnNoDb = findButtonMeta(modalNoDbTpl, "Current Database");
    const allBtnNoDb = findButtonMeta(modalNoDbTpl, "All Databases");
    assert.equal(curBtnNoDb?.disabled, true);
    assert.equal(curBtnNoDb?.attrs.includes("data-autofocus"), false);
    assert.equal(allBtnNoDb?.disabled, false);
    assert.equal(allBtnNoDb?.attrs.includes("data-autofocus"), true);
    assert.equal(
      /** @type {DomElement | null} */ (
        harness.activeElement
      )?.textContent?.trim(),
      "All Databases"
    );

    // Idle Cancel closes modal cleanly.
    const idleCancelBtn = findClickHandler(modalNoDbTpl, "Cancel");
    assert.ok(idleCancelBtn);
    idleCancelBtn();
    assert.equal(currentModal(), null);

    // 3. Databases present + active DB selected: Usage visible alongside Export, Current Database enabled & autofocused.
    app.state.databases = [
      {
        projectId: "a",
        databaseId: "d1",
        rootPath: "projects/a/databases/d1/documents",
      },
    ];
    app.state.activeProjectId = "a";
    app.state.activeDatabaseId = "d1";

    const topbarWithDb = app.renderTopbar();
    assert.ok(findClickHandler(topbarWithDb, "Export"));
    const usageBtnWithDb = findClickHandler(topbarWithDb, "Usage");
    assert.ok(usageBtnWithDb);
    usageBtnWithDb();

    const modalActiveTpl = app.renderModal();
    assert.ok(visibleText(modalActiveTpl).includes("Active database: a/d1"));
    const curBtnActive = findButtonMeta(modalActiveTpl, "Current Database");
    const allBtnActive = findButtonMeta(modalActiveTpl, "All Databases");
    assert.equal(curBtnActive?.disabled, false);
    assert.equal(curBtnActive?.attrs.includes("data-autofocus"), true);
    assert.equal(allBtnActive?.disabled, false);
    assert.equal(allBtnActive?.attrs.includes("data-autofocus"), false);
    assert.equal(
      /** @type {DomElement | null} */ (
        harness.activeElement
      )?.textContent?.trim(),
      "Current Database"
    );

    // Idle Escape closes modal.
    harness.docKeydownListeners[0]?.({ key: "Escape", preventDefault() {} });
    assert.equal(currentModal(), null);
  });

  test("usage_summary_download_scopes_busy_labels_blob_revoke_and_toast", async () => {
    const timers = installFakeTimers();
    try {
      app.state.databases = [
        {
          projectId: "a",
          databaseId: "d1",
          rootPath: "projects/a/databases/d1/documents",
        },
      ];
      app.state.activeProjectId = "a";
      app.state.activeDatabaseId = "d1";

      /** @type {Array<{ url: string, init: RequestInit }>} */
      const fetchCalls = [];
      /** @type {ReturnType<typeof deferred> | null} */
      let downloadDeferred = null;
      /** @type {() => unknown} */
      let nextResp = () =>
        blobResponse('{"metadata":{"schemaVersion":1}}', 200, {
          "Content-Disposition":
            'inline; filename="firestore-emulator-usage-summary-20261130T154512Z.json"',
        });

      harness.fetchImpl = async (url, init) => {
        fetchCalls.push({ url, init: init ?? {} });
        if (downloadDeferred) {
          await downloadDeferred.promise;
        }
        return nextResp();
      };

      // 1. All Databases download: busyScope='all', active label -> Downloading..., Cancel stays enabled.
      findClickHandler(app.renderTopbar(), "Usage")?.();
      downloadDeferred = deferred();
      const allBtn = findClickHandler(app.renderModal(), "All Databases");
      assert.ok(allBtn);
      const allPromise = allBtn();

      const busyAllModal = currentModal();
      assert.equal(busyAllModal?.kind, "usage_summary");
      assert.equal(busyAllModal.busy, true);
      assert.equal(busyAllModal.busyScope, "all");
      assert.ok(busyAllModal.abortController instanceof AbortController);

      const busyAllTpl = app.renderModal();
      assert.equal(findButtonMeta(busyAllTpl, "Downloading...")?.disabled, true);
      assert.equal(findButtonMeta(busyAllTpl, "All Databases"), null);
      assert.equal(
        findButtonMeta(busyAllTpl, "Current Database")?.disabled,
        true
      );
      assert.equal(findButtonMeta(busyAllTpl, "✕")?.disabled, true);
      assert.equal(
        findButtonMeta(busyAllTpl, "Cancel")?.disabled,
        false,
        "Cancel must remain enabled while busy"
      );

      downloadDeferred.resolve(undefined);
      downloadDeferred = null;
      await allPromise;

      assert.equal(currentModal(), null);
      assert.equal(fetchCalls.at(-1)?.url, "/emulator/v1/usage-summary");
      assert.ok(fetchCalls.at(-1)?.init.signal instanceof AbortSignal);
      assert.equal(
        createdAnchors.at(-1)?.download,
        "firestore-emulator-usage-summary-20261130T154512Z.json"
      );
      assert.equal(createdAnchors.at(-1)?.href, "blob:mock/1");
      assert.equal(createdAnchors.at(-1)?.style.display, "none");
      assert.equal(createdAnchors.at(-1)?.clicked, true);
      assert.equal(appendedAnchors.length, 1);
      assert.equal(removedAnchors.length, 1);
      assert.equal(revokedObjectUrls.length, 0);
      assert.ok(
        app.state.toasts.some(
          (t) =>
            t.tone === "info" &&
            t.text ===
              "Downloaded usage summary firestore-emulator-usage-summary-20261130T154512Z.json"
        )
      );

      await timers.advanceTimers(60_000);
      assert.deepEqual(revokedObjectUrls, ["blob:mock/1"]);

      // 2. Current Database download: busyScope='current', repeatable ?database= param.
      app.state.toasts = [];
      nextResp = () =>
        blobResponse('{"metadata":{"schemaVersion":1}}', 200, {
          "Content-Disposition":
            'inline; filename="a-d1-usage-summary-20261130T154512Z.json"',
        });
      findClickHandler(app.renderTopbar(), "Usage")?.();
      downloadDeferred = deferred();
      const curBtn = findClickHandler(app.renderModal(), "Current Database");
      assert.ok(curBtn);
      const curPromise = curBtn();

      const busyCurModal = currentModal();
      assert.equal(busyCurModal?.kind, "usage_summary");
      assert.equal(busyCurModal.busy, true);
      assert.equal(busyCurModal.busyScope, "current");

      const busyCurTpl = app.renderModal();
      assert.equal(findButtonMeta(busyCurTpl, "Downloading...")?.disabled, true);
      assert.equal(findButtonMeta(busyCurTpl, "Current Database"), null);
      assert.equal(findButtonMeta(busyCurTpl, "All Databases")?.disabled, true);
      assert.equal(findButtonMeta(busyCurTpl, "Cancel")?.disabled, false);

      downloadDeferred.resolve(undefined);
      downloadDeferred = null;
      await curPromise;

      assert.equal(currentModal(), null);
      assert.equal(
        fetchCalls.at(-1)?.url,
        "/emulator/v1/usage-summary?database=projects%2Fa%2Fdatabases%2Fd1%2Fdocuments"
      );
      assert.equal(
        createdAnchors.at(-1)?.download,
        "a-d1-usage-summary-20261130T154512Z.json"
      );
      assert.ok(
        app.state.toasts.some(
          (t) =>
            t.tone === "info" &&
            t.text ===
              "Downloaded usage summary a-d1-usage-summary-20261130T154512Z.json"
        )
      );

      // 3. Missing Content-Disposition falls back to .json (not .fsemu) and works when document.body is absent.
      const savedBody = docObj.body;
      docObj.body = null;
      nextResp = () => blobResponse('{"metadata":{"schemaVersion":1}}', 200, {});
      findClickHandler(app.renderTopbar(), "Usage")?.();
      await findClickHandler(app.renderModal(), "All Databases")?.();
      docObj.body = savedBody;
      assert.equal(
        createdAnchors.at(-1)?.download,
        "firestore-emulator-usage-summary.json"
      );

      // 4. downloadBlob anchor click throwing cleans up anchor in finally, schedules revoke, clears abortController, and shows error.
      const prevCreateElement = /** @type {(tag: string) => unknown} */ (
        docObj.createElement
      );
      docObj.createElement = (/** @type {string} */ tag) => {
        const el = prevCreateElement(tag);
        if (String(tag).toLowerCase() === "a") {
          /** @type {MockAnchorElement} */ (el).click = () => {
            throw new Error("download blocked");
          };
        }
        return el;
      };
      const removedBeforeThrow = removedAnchors.length;
      const revokedBeforeThrow = revokedObjectUrls.length;
      findClickHandler(app.renderTopbar(), "Usage")?.();
      await findClickHandler(app.renderModal(), "All Databases")?.();
      docObj.createElement = prevCreateElement;

      assert.equal(removedAnchors.length, removedBeforeThrow + 1);
      assert.equal(revokedObjectUrls.length, revokedBeforeThrow);
      const errModal = currentModal();
      assert.equal(errModal?.kind, "usage_summary");
      assert.equal(errModal.busy, false);
      assert.equal(errModal.busyScope, null);
      assert.equal(errModal.abortController, null);
      assert.ok(errModal.error?.includes("download blocked"));
      await timers.advanceTimers(60_000);
      assert.deepEqual(
        revokedObjectUrls,
        createdObjectUrls.map((entry) => entry.url)
      );
    } finally {
      timers.restore();
    }
  });

  test("usage_summary_cancel_abort_busy_locks_and_late_resolution_guards", async () => {
    app.state.databases = [
      {
        projectId: "a",
        databaseId: "d1",
        rootPath: "projects/a/databases/d1/documents",
      },
    ];
    app.state.activeProjectId = "a";
    app.state.activeDatabaseId = "d1";

    // 1. Cancelling mid-flight rejects fetch with AbortError, leaves Escape & backdrop locked while busy, and resets to idle without error.
    /** @type {AbortSignal | null} */
    let capturedSignal = null;
    harness.fetchImpl = (_url, init) =>
      new Promise((_resolve, reject) => {
        capturedSignal = /** @type {AbortSignal | null} */ (
          init?.signal ?? null
        );
        capturedSignal?.addEventListener("abort", () => {
          reject(Object.assign(new Error("Aborted"), { name: "AbortError" }));
        });
      });

    findClickHandler(app.renderTopbar(), "Usage")?.();
    const allBtn1 = findClickHandler(app.renderModal(), "All Databases");
    assert.ok(allBtn1);
    const abortRun = allBtn1();

    assert.ok(capturedSignal);
    assert.equal(/** @type {AbortSignal} */ (capturedSignal).aborted, false);

    // Escape & backdrop click remain locked while busy.
    let escapePrevented = false;
    harness.docKeydownListeners[0]?.({
      key: "Escape",
      preventDefault() {
        escapePrevented = true;
      },
    });
    assert.equal(escapePrevented, false);
    assert.equal(currentModal()?.kind, "usage_summary");
    assert.equal(/** @type {AbortSignal} */ (capturedSignal).aborted, false);

    const backdropInfo = findElementByClass(app.renderModal(), "modal-backdrop");
    assert.ok(backdropInfo?.handlers.mousedown && backdropInfo.handlers.click);
    const backdropTarget = { kind: "backdrop" };
    backdropInfo.handlers.mousedown({
      target: backdropTarget,
      currentTarget: backdropTarget,
    });
    backdropInfo.handlers.click({
      target: backdropTarget,
      currentTarget: backdropTarget,
    });
    assert.equal(currentModal()?.kind, "usage_summary");
    assert.equal(currentModal()?.busy, true);

    // Clicking Cancel while busy aborts request without setting error.
    const busyCancelBtn = findClickHandler(app.renderModal(), "Cancel");
    assert.ok(busyCancelBtn);
    busyCancelBtn();
    assert.equal(/** @type {AbortSignal} */ (capturedSignal).aborted, true);
    await abortRun;

    const afterAbortModal = currentModal();
    assert.equal(afterAbortModal?.kind, "usage_summary");
    assert.equal(afterAbortModal.busy, false);
    assert.equal(afterAbortModal.busyScope, null);
    assert.equal(afterAbortModal.abortController, null);
    assert.equal(afterAbortModal.error, null);
    assert.equal(createdAnchors.length, 0);
    assert.equal(createdObjectUrls.length, 0);
    assert.equal(app.state.toasts.length, 0);

    const afterAbortTpl = app.renderModal();
    assert.equal(renderTemplateMarkup(afterAbortTpl).includes('role="alert"'), false);
    assert.equal(
      findButtonMeta(afterAbortTpl, "Current Database")?.disabled,
      false
    );
    assert.equal(findButtonMeta(afterAbortTpl, "All Databases")?.disabled, false);

    // Idle Cancel now closes the modal.
    findClickHandler(afterAbortTpl, "Cancel")?.();
    assert.equal(currentModal(), null);

    // 2. Post-resolution abort guard: if response resolves after signal.aborted is already true, skip downloadBlob & toast.
    /** @type {ReturnType<typeof deferred> | null} */
    let lateResolveDeferred = deferred();
    harness.fetchImpl = async () => {
      await lateResolveDeferred?.promise;
      return blobResponse('{"metadata":{"schemaVersion":1}}', 200, {
        "Content-Disposition": 'inline; filename="late.json"',
      });
    };

    findClickHandler(app.renderTopbar(), "Usage")?.();
    const lateBtn = findClickHandler(app.renderModal(), "All Databases");
    assert.ok(lateBtn);
    const latePromise = lateBtn();

    findClickHandler(app.renderModal(), "Cancel")?.();
    assert.equal(
      currentModal()?.kind === "usage_summary" &&
        currentModal()?.abortController?.signal.aborted,
      true
    );
    lateResolveDeferred.resolve(undefined);
    lateResolveDeferred = null;
    await latePromise;

    const postLateAbortModal = currentModal();
    assert.equal(postLateAbortModal?.kind, "usage_summary");
    assert.equal(postLateAbortModal.busy, false);
    assert.equal(postLateAbortModal.busyScope, null);
    assert.equal(postLateAbortModal.abortController, null);
    assert.equal(postLateAbortModal.error, null);
    assert.equal(createdAnchors.length, 0);
    assert.equal(createdObjectUrls.length, 0);
    assert.equal(app.state.toasts.length, 0);

    // 3. Stale-modal guard: if state.modal changed while in-flight, resolving/rejecting does not download, toast, or clobber state.modal.
    lateResolveDeferred = deferred();
    const origModal = currentModal();
    assert.equal(origModal?.kind, "usage_summary");
    const stalePromise = findClickHandler(app.renderModal(), "All Databases")?.();
    assert.ok(stalePromise);
    app.state.modal = null;
    lateResolveDeferred.resolve(undefined);
    lateResolveDeferred = null;
    await stalePromise;

    assert.equal(currentModal(), null);
    assert.equal(origModal.busy, false);
    assert.equal(origModal.busyScope, null);
    assert.equal(origModal.abortController, null);
    assert.equal(createdAnchors.length, 0);
    assert.equal(app.state.toasts.length, 0);

    // 4. Stale-modal rejection guard: if state.modal changed while in-flight and fetch rejects, do not set error or clobber state.modal.
    /** @type {ReturnType<typeof deferred> | null} */
    let lateRejectDeferred = deferred();
    harness.fetchImpl = async () => {
      await lateRejectDeferred?.promise;
      return blobResponse('{"metadata":{"schemaVersion":1}}', 200);
    };
    findClickHandler(app.renderTopbar(), "Usage")?.();
    const origRejectModal = currentModal();
    assert.equal(origRejectModal?.kind, "usage_summary");
    const staleRejectPromise = findClickHandler(
      app.renderModal(),
      "All Databases"
    )?.();
    assert.ok(staleRejectPromise);
    app.state.modal = null;
    lateRejectDeferred.reject(new Error("late failure"));
    lateRejectDeferred = null;
    await staleRejectPromise;

    assert.equal(currentModal(), null);
    assert.equal(origRejectModal.busy, false);
    assert.equal(origRejectModal.busyScope, null);
    assert.equal(origRejectModal.abortController, null);
    assert.equal(origRejectModal.error, null);
    assert.equal(app.state.toasts.length, 0);
  });

  test("usage_summary_409_and_404_error_handling_and_retry", async () => {
    app.state.databases = [
      {
        projectId: "a",
        databaseId: "d1",
        rootPath: "projects/a/databases/d1/documents",
      },
    ];
    app.state.activeProjectId = "a";
    app.state.activeDatabaseId = "d1";

    /** @type {'409' | '404' | 'ok'} */
    let mode = "409";
    harness.fetchImpl = async () => {
      if (mode === "409") {
        return jsonResponse(
          {
            error: {
              code: 409,
              status: "ABORTED",
              message: "A usage summary scan is already in progress",
            },
          },
          409
        );
      }
      if (mode === "404") {
        return jsonResponse(
          {
            error: {
              code: 404,
              status: "NOT_FOUND",
              message:
                "database not found: projects/a/databases/d1/documents",
            },
          },
          404
        );
      }
      return blobResponse('{"metadata":{"schemaVersion":1}}', 200, {
        "Content-Disposition": 'inline; filename="recovered.json"',
      });
    };

    findClickHandler(app.renderTopbar(), "Usage")?.();

    // 409 Conflict
    await findClickHandler(app.renderModal(), "All Databases")?.();
    const modal409 = currentModal();
    assert.equal(modal409?.kind, "usage_summary");
    assert.equal(modal409.busy, false);
    assert.equal(modal409.busyScope, null);
    assert.equal(modal409.abortController, null);
    assert.equal(modal409.error, "A usage summary scan is already in progress");

    const markup409 = renderTemplateMarkup(app.renderModal());
    assert.ok(markup409.includes('class="error-banner modal-banner"'));
    assert.ok(markup409.includes('role="alert"'));
    assert.ok(
      markup409.includes("A usage summary scan is already in progress")
    );
    assert.equal(
      findButtonMeta(app.renderModal(), "Current Database")?.disabled,
      false
    );
    assert.equal(
      findButtonMeta(app.renderModal(), "All Databases")?.disabled,
      false
    );

    // 404 Not Found
    mode = "404";
    await findClickHandler(app.renderModal(), "Current Database")?.();
    const modal404 = currentModal();
    assert.equal(modal404?.kind, "usage_summary");
    assert.equal(modal404.busy, false);
    assert.equal(modal404.busyScope, null);
    assert.equal(modal404.abortController, null);
    assert.equal(
      modal404.error,
      "database not found: projects/a/databases/d1/documents"
    );

    const markup404 = renderTemplateMarkup(app.renderModal());
    assert.ok(markup404.includes('role="alert"'));
    assert.ok(
      markup404.includes(
        "database not found: projects/a/databases/d1/documents"
      )
    );
    assert.equal(
      findButtonMeta(app.renderModal(), "Current Database")?.disabled,
      false
    );
    assert.equal(
      findButtonMeta(app.renderModal(), "All Databases")?.disabled,
      false
    );

    // Successful retry clears error and downloads file.
    mode = "ok";
    await findClickHandler(app.renderModal(), "All Databases")?.();
    assert.equal(currentModal(), null);
    assert.equal(createdAnchors.at(-1)?.download, "recovered.json");
    assert.ok(
      app.state.toasts.some(
        (t) =>
          t.tone === "info" && t.text === "Downloaded usage summary recovered.json"
      )
    );
  });

  test("usage_summary_a11y_focus_trap_busy_recovery_close_and_double_click_guard", async () => {
    app.state.databases = [
      {
        projectId: "a",
        databaseId: "d1",
        rootPath: "projects/a/databases/d1/documents",
      },
    ];
    app.state.activeProjectId = "a";
    app.state.activeDatabaseId = "d1";

    const usageTriggerBtn = {
      isConnected: true,
      focusCalls: 0,
      focus() {
        this.focusCalls++;
        harness.activeElement = this;
      },
    };

    // 1. Opening sets aria-describedby & focuses autofocus button, Tab/Shift+Tab wrap, and Escape / X / Cancel restore focus to trigger.
    for (const closeVia of /** @type {const} */ (["escape", "close_x", "cancel"])) {
      usageTriggerBtn.focusCalls = 0;
      harness.activeElement = usageTriggerBtn;
      findClickHandler(app.renderTopbar(), "Usage")?.();

      const dialogEl = modalRootEl.querySelector('[role="dialog"]');
      assert.ok(dialogEl);
      assert.equal(
        dialogEl.getAttribute("aria-describedby"),
        "usage-summary-resource-notice"
      );
      assert.ok(
        modalRootEl
          .querySelectorAll("[id]")
          .some((el) => el.getAttribute("id") === "usage-summary-resource-notice")
      );

      const buttons = dialogEl.querySelectorAll("button:not([disabled])");
      assert.deepEqual(
        buttons.map((b) => b.textContent.trim()),
        ["✕", "Current Database", "All Databases", "Cancel"]
      );
      assert.equal(harness.activeElement, buttons[1]);

      // Tab from last focusable (Cancel) wraps to first (X); Shift+Tab wraps back to last (Cancel).
      buttons[3].focus();
      let preventedTab = false;
      harness.docKeydownListeners[0]?.({
        key: "Tab",
        shiftKey: false,
        preventDefault() {
          preventedTab = true;
        },
      });
      assert.equal(preventedTab, true);
      assert.equal(harness.activeElement, buttons[0]);

      let preventedShiftTab = false;
      harness.docKeydownListeners[0]?.({
        key: "Tab",
        shiftKey: true,
        preventDefault() {
          preventedShiftTab = true;
        },
      });
      assert.equal(preventedShiftTab, true);
      assert.equal(harness.activeElement, buttons[3]);

      if (closeVia === "escape") {
        harness.docKeydownListeners[0]?.({
          key: "Escape",
          preventDefault() {},
        });
      } else if (closeVia === "close_x") {
        findClickHandler(app.renderModal(), "✕")?.();
      } else {
        findClickHandler(app.renderModal(), "Cancel")?.();
      }

      assert.equal(app.state.modal, null);
      assert.equal(harness.docKeydownListeners.length, 0);
      assert.equal(usageTriggerBtn.focusCalls, 1);
      assert.equal(harness.activeElement, usageTriggerBtn);
    }

    // 2. While busy: focus moves off disabled download button onto Cancel, recovers from null/body drops, Tab wraps safely, double-click ignores second call, and completion restores focus.
    let fetchCount = 0;
    /** @type {ReturnType<typeof deferred> | null} */
    let pendingFetch = deferred();
    harness.fetchImpl = async (url) => {
      if (url === "/emulator/v1/usage-summary") {
        fetchCount++;
        await pendingFetch?.promise;
        return blobResponse('{"metadata":{"schemaVersion":1}}', 200, {
          "Content-Disposition": 'inline; filename="focus-check.json"',
        });
      }
      return jsonResponse([]);
    };

    usageTriggerBtn.focusCalls = 0;
    harness.activeElement = usageTriggerBtn;
    findClickHandler(app.renderTopbar(), "Usage")?.();

    const busyAllHandler = findClickHandler(app.renderModal(), "All Databases");
    assert.ok(busyAllHandler);
    const dialogBeforeBusy = modalRootEl.querySelector('[role="dialog"]');
    assert.ok(dialogBeforeBusy);
    const allDomBtn = dialogBeforeBusy
      .querySelectorAll("button:not([disabled])")
      .find((b) => b.textContent.trim() === "All Databases");
    assert.ok(allDomBtn);
    allDomBtn.focus();

    const p1 = busyAllHandler();
    const p2 = busyAllHandler();

    assert.equal(fetchCount, 1);
    assert.equal(app.state.modal?.busy, true);
    assert.equal(allDomBtn.hasAttribute("disabled"), true);
    assert.equal(
      /** @type {DomElement | null} */ (harness.activeElement)?.textContent.trim(),
      "Cancel",
      "busy transition must move focus from disabled button onto Cancel"
    );

    // Simulate browser focus drop to document.body / outside dialog during a re-render while busy.
    harness.activeElement = null;
    await app.toggleSsePaused();
    const busyCancelDom = modalRootEl
      .querySelector('[role="dialog"]')
      ?.querySelectorAll("button:not([disabled])");
    assert.equal(busyCancelDom?.length, 1);
    assert.equal(busyCancelDom?.[0]?.textContent.trim(), "Cancel");
    assert.equal(harness.activeElement, busyCancelDom?.[0]);

    let busyTabPrevented = false;
    harness.docKeydownListeners[0]?.({
      key: "Tab",
      shiftKey: false,
      preventDefault() {
        busyTabPrevented = true;
      },
    });
    assert.equal(busyTabPrevented, true);
    assert.equal(harness.activeElement, busyCancelDom?.[0]);

    pendingFetch.resolve(undefined);
    pendingFetch = null;
    await Promise.all([p1, p2]);

    assert.equal(fetchCount, 1);
    assert.equal(app.state.modal, null);
    assert.equal(usageTriggerBtn.focusCalls, 1);
    assert.equal(harness.activeElement, usageTriggerBtn);
  });
});
