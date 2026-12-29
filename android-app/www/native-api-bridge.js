(() => {
  const backend = window.OUR_SEARCH_CONFIG?.backendUrl;

  if (!backend || !window.OUR_SEARCH_CONFIG?.isNativeApp) {
    return;
  }

  const originalFetch = window.fetch.bind(window);

  window.fetch = function (resource, options) {
    if (typeof resource === 'string' || resource instanceof URL) {
      const path = resource.toString();

      if (path.startsWith('/api/') || path.startsWith('/ai/')) {
        resource = backend.replace(/\/$/, '') + path;
      }
    }

    return originalFetch(resource, options);
  };

  console.log('OUR SEARCH native API bridge ready.');
})();
