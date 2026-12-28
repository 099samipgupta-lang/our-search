(function () {
  'use strict';

  const KEY = 'our_search_appearance';
  const media = window.matchMedia('(prefers-color-scheme: dark)');

  function getPreference() {
    const saved = localStorage.getItem(KEY);
    return ['system', 'light', 'dark'].includes(saved) ? saved : 'system';
  }

  function applyTheme() {
    const preference = getPreference();
    const resolved = preference === 'system'
      ? (media.matches ? 'dark' : 'light')
      : preference;

    const root = document.documentElement;
    root.dataset.appearance = preference;
    root.dataset.theme = resolved;
    root.style.colorScheme = resolved;

    const themeColor = document.querySelector('meta[name="theme-color"]');
    if (themeColor) {
      themeColor.setAttribute('content', resolved === 'dark' ? '#080b14' : '#ffffff');
    }

    window.dispatchEvent(new CustomEvent('our-search-theme-change', {
      detail: { preference, theme: resolved }
    }));
  }

  window.OUR_SEARCH_THEME = {
    key: KEY,
    getPreference,
    apply: function (preference) {
      if (!['system', 'light', 'dark'].includes(preference)) return;
      localStorage.setItem(KEY, preference);
      applyTheme();
    }
  };

  applyTheme();

  if (media.addEventListener) {
    media.addEventListener('change', function () {
      if (getPreference() === 'system') applyTheme();
    });
  } else if (media.addListener) {
    media.addListener(function () {
      if (getPreference() === 'system') applyTheme();
    });
  }

  window.addEventListener('storage', function (event) {
    if (event.key === KEY) applyTheme();
  });
})();
