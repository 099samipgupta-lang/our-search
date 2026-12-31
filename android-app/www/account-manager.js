(function () {
  "use strict";

  const PROJECT_REF = "rxhyxmfayalrjmicsomm";
  const DEFAULT_KEY = "sb-" + PROJECT_REF + "-auth-token";
  const ACCOUNT_PREFIX = "our-search-auth-";
  const ACCOUNTS_KEY = "our_search.accounts.v1";
  const ACTIVE_KEY = "our_search.active_account.v1";
  const PENDING_KEY = "our_search.pending_account.v1";

  function readJSON(key, fallback) {
    try {
      return JSON.parse(localStorage.getItem(key)) || fallback;
    } catch (_) {
      return fallback;
    }
  }

  function accounts() {
    const value = readJSON(ACCOUNTS_KEY, []);
    return Array.isArray(value) ? value : [];
  }

  function saveAccounts(value) {
    localStorage.setItem(ACCOUNTS_KEY, JSON.stringify(value));
  }

  function getPendingStorageKey() {
    return localStorage.getItem(PENDING_KEY) || "";
  }

  function authStorageKey() {
    if (location.pathname === "/profile.html" &&
        new URLSearchParams(location.search).get("add_account") === "1") {
      const pendingKey = getPendingStorageKey();
      if (!pendingKey) {
        throw new Error("Missing pending account storage key. Please start Add Account again.");
      }
      return pendingKey;
    }

    const activeId = localStorage.getItem(ACTIVE_KEY);
    const active = accounts().find(item => item && item.id === activeId);
    return active?.storageKey || DEFAULT_KEY;
  }

  function registerSession(session, sourceKey) {
    const user = session?.user;
    if (!user?.id) return false;

    const id = String(user.id);
    const key = sourceKey || authStorageKey();
    const list = accounts().filter(item => item && item.id !== id);

    list.push({
      id,
      email: user.user_metadata?.our_search_visible_email || user.email || "",
      name: user.user_metadata?.full_name ||
            user.user_metadata?.name ||
            user.email || "OUR SEARCH account",
      avatar: user.user_metadata?.avatar_url ||
              user.user_metadata?.picture || "",
      storageKey: key
    });

    saveAccounts(list);
    localStorage.setItem(ACTIVE_KEY, id);

    if (key === getPendingStorageKey()) {
      localStorage.removeItem(PENDING_KEY);

      if (location.pathname === "/profile.html" &&
          new URLSearchParams(location.search).get("add_account") === "1") {
        location.replace("/profile.html");
      }
    }

    return true;
  }

  function sessionFromStorage(key) {
    return readJSON(key, null);
  }

  function activeAccessToken() {
    const activeId = localStorage.getItem(ACTIVE_KEY);
    const active = accounts().find(item => item && item.id === activeId);
    if (!active?.storageKey) return "";

    const stored = sessionFromStorage(active.storageKey);
    const session = stored?.currentSession || stored?.session || stored;
    return session?.access_token || "";
  }

  function userFromSession(session) {
    return session?.user || session?.currentSession?.user || null;
  }

  // Preserve the original Supabase storage key for existing sessions.
  const oldSession = sessionFromStorage(DEFAULT_KEY);
  const oldUser = userFromSession(oldSession);

  if (oldUser?.id) {
    const list = accounts();
    const existing = list.find(item => item && item.id === String(oldUser.id));

    if (!existing) {
      list.push({
        id: String(oldUser.id),
        email: oldUser.email || "",
        name: oldUser.user_metadata?.full_name ||
              oldUser.user_metadata?.name ||
              oldUser.email || "OUR SEARCH account",
        avatar: oldUser.user_metadata?.avatar_url ||
                oldUser.user_metadata?.picture || "",
        storageKey: DEFAULT_KEY
      });
      saveAccounts(list);
    }

    if (!localStorage.getItem(ACTIVE_KEY)) {
      localStorage.setItem(ACTIVE_KEY, String(oldUser.id));
    }
  }

  function removeActiveAccount() {
    const activeId = localStorage.getItem(ACTIVE_KEY);
    const remaining = accounts().filter(item => item && item.id !== activeId);

    saveAccounts(remaining);
    localStorage.removeItem(ACTIVE_KEY);

    const next = remaining.find(item =>
      item.storageKey && localStorage.getItem(item.storageKey)
    );

    if (next) {
      localStorage.setItem(ACTIVE_KEY, next.id);
      return true;
    }

    return false;
  }

  window.ourSearchAuthStorageKey = authStorageKey;
  window.ourSearchActiveAccessToken = activeAccessToken;
  window.ourSearchRegisterSession = registerSession;
  window.ourSearchRemoveActiveAccount = removeActiveAccount;

  function closeSwitcher() {
    document.getElementById("ourSearchAccountOverlay")?.remove();
  }

  function openSwitcher() {
    closeSwitcher();

    const overlay = document.createElement("div");
    overlay.id = "ourSearchAccountOverlay";
    overlay.style.cssText =
      "position:fixed;inset:0;z-index:99999;background:#0009;" +
      "display:flex;align-items:flex-end;justify-content:center;" +
      "font-family:system-ui,sans-serif;";

    const panel = document.createElement("section");
    panel.setAttribute("role", "dialog");
    panel.setAttribute("aria-modal", "true");
    panel.setAttribute("aria-label", "Switch account");
    panel.style.cssText =
      "width:min(100%,480px);max-height:75vh;overflow:auto;" +
      "background:#111725;color:#f4f7ff;border:1px solid #34425a;" +
      "border-radius:22px 22px 0 0;padding:22px;" +
      "box-sizing:border-box;box-shadow:0 -12px 45px #0006;";

    const heading = document.createElement("h2");
    heading.textContent = "Switch account";
    heading.style.cssText = "font-size:20px;margin:0 0 16px;";
    panel.appendChild(heading);

    const list = accounts();
    const activeId = localStorage.getItem(ACTIVE_KEY);

    list.forEach(item => {
      if (!item?.id) return;

      const button = document.createElement("button");
      button.type = "button";
      button.style.cssText =
        "display:flex;align-items:center;gap:12px;width:100%;" +
        "padding:13px 10px;margin:5px 0;border:1px solid #34425a;" +
        "border-radius:12px;background:#192438;color:#f4f7ff;" +
        "text-align:left;font:inherit;";

      const avatar = document.createElement("span");
      avatar.textContent = (item.name || item.email || "U").charAt(0).toUpperCase();
      avatar.style.cssText =
        "width:42px;height:42px;flex-shrink:0;border-radius:50%;" +
        "display:grid;place-items:center;background:#263c55;font-weight:800;";

      const details = document.createElement("span");
      details.style.cssText = "flex:1;min-width:0;";

      const name = document.createElement("strong");
      name.textContent = item.name || "OUR SEARCH account";
      name.style.cssText = "display:block;overflow-wrap:anywhere;";

      const email = document.createElement("small");
      email.textContent = item.email || "";
      email.style.cssText = "display:block;color:#9aa8c0;margin-top:3px;";

      details.append(name, email);
      button.append(avatar, details);

      if (item.id === activeId) {
        const active = document.createElement("span");
        active.textContent = "✓";
        active.style.color = "#66e7ff";
        button.appendChild(active);
      }

      button.addEventListener("click", function () {
        if (item.id === activeId) {
          closeSwitcher();
          return;
        }

        if (!item.storageKey || !localStorage.getItem(item.storageKey)) {
          alert("This account session is unavailable. Please add the account again.");
          return;
        }

        localStorage.setItem(ACTIVE_KEY, item.id);
        closeSwitcher();
        location.reload();
      });

      panel.appendChild(button);
    });

    const add = document.createElement("button");
    add.type = "button";
    add.textContent = "＋  Add account";
    add.style.cssText =
      "width:100%;padding:15px;margin-top:14px;border:1px solid #66e7ff;" +
      "border-radius:12px;background:#172b3b;color:#66e7ff;" +
      "font:700 15px system-ui;";

    add.addEventListener("click", function () {
      const pending = "our-search-pending-" +
        (crypto.randomUUID ? crypto.randomUUID() :
          Date.now() + "-" + Math.random().toString(36).slice(2));
      localStorage.setItem(PENDING_KEY, pending);
      location.href = "/profile.html?add_account=1";
    });

    const close = document.createElement("button");
    close.type = "button";
    close.textContent = "Cancel";
    close.style.cssText =
      "width:100%;padding:13px;margin-top:9px;border:0;" +
      "border-radius:12px;background:#263248;color:white;font:600 14px system-ui;";
    close.addEventListener("click", closeSwitcher);

    panel.append(add, close);
    overlay.appendChild(panel);

    overlay.addEventListener("click", function (event) {
      if (event.target === overlay) closeSwitcher();
    });

    document.body.appendChild(overlay);
  }

  // Long-press the Profile navigation item to open the account switcher.
  document.addEventListener("DOMContentLoaded", function () {
    document.querySelectorAll('nav a[href="/profile.html"]').forEach(link => {
      let pressTimer = null;
      let longPressed = false;

      function cancelPress() {
        if (pressTimer) clearTimeout(pressTimer);
        pressTimer = null;
      }

      link.addEventListener("pointerdown", function () {
        longPressed = false;
        cancelPress();
        pressTimer = setTimeout(function () {
          longPressed = true;
          openSwitcher();
        }, 550);
      });

      ["pointerup", "pointerleave", "pointercancel"].forEach(type => {
        link.addEventListener(type, cancelPress);
      });

      link.addEventListener("click", function (event) {
        if (longPressed) {
          event.preventDefault();
          event.stopPropagation();
          longPressed = false;
        }
      }, true);

      link.addEventListener("contextmenu", function (event) {
        event.preventDefault();
        openSwitcher();
      });
    });
  });
})();
