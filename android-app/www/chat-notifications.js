(async function () {
  try {
    const navStyle = document.createElement('style');
    navStyle.textContent = `
      .home-switcher {
        position:fixed;left:0;right:0;bottom:0;z-index:100;
        display:flex;justify-content:center;gap:2px;
        padding:8px 12px calc(8px + env(safe-area-inset-bottom));
        background:rgba(7,17,31,.96);
        border-top:1px solid #273247;
        backdrop-filter:blur(18px);
      }
      .home-switcher a {
        position:relative;display:flex;flex:1;min-width:0;
        flex-direction:column;align-items:center;justify-content:center;
        gap:4px;padding:5px;color:#9aa8c0;
        text-decoration:none;font-size:12px;font-weight:650;
      }
      .home-switcher .home-nav-icon {font-size:23px;line-height:1.2}
      nav a[href="/chat.html"] {position:relative}
      .chat-nav-dot {
        position:absolute;top:4px;left:calc(50% + 8px);
        width:10px;height:10px;border-radius:50%;
        background:#e53935;border:2px solid #0a1728;
        pointer-events:none;z-index:2;
      }
    `;
    document.head.appendChild(navStyle);
    if (!window.ourSearchAuthStorageKey) {
      await new Promise((resolve, reject) => {
        const s = document.createElement('script');
        s.src = '/account-manager.js';
        s.onload = resolve;
        s.onerror = reject;
        document.head.appendChild(s);
      });
    }

    const html = await fetch('/profile.html').then(r => r.text());
    const url = html.match(/SUPABASE_URL\s*=\s*['"]([^'"]+)/)?.[1];
    const key = html.match(/SUPABASE_ANON_KEY\s*=\s*['"]([^'"]+)/)?.[1];
    if (!url || !key) return;

    const { createClient } = await import('https://esm.sh/@supabase/supabase-js@2');
    const db = createClient(url, key, {
      auth: {
        storageKey: window.ourSearchAuthStorageKey(),
        persistSession: true,
        autoRefreshToken: true
      }
    });

    const { data: auth } = await db.auth.getUser();
    const user = auth?.user;
    if (!user) return;

    function setDot(show) {
      document.querySelectorAll('[data-chat-unread-dot]').forEach(dot => {
        dot.hidden = !show;
      });
    }

    async function refresh() {
      const { data: conversations, error } = await db.from('conversations')
        .select('id')
        .or(`participant_one.eq.${user.id},participant_two.eq.${user.id}`);
      if (error) throw error;

      const ids = (conversations || []).map(c => c.id);
      if (!ids.length) return setDot(false);

      const { data: reads, error: readError } = await db.from('conversation_reads')
        .select('conversation_id,last_read_at')
        .eq('user_id', user.id);
      if (readError) throw readError;

      const readMap = new Map((reads || []).map(r => [
        r.conversation_id, new Date(r.last_read_at).getTime()
      ]));

      const { data: messages, error: messageError } = await db.from('messages')
        .select('conversation_id,created_at')
        .in('conversation_id', ids)
        .neq('sender_id', user.id);
      if (messageError) throw messageError;

      const unread = (messages || []).some(m =>
        new Date(m.created_at).getTime() >
        (readMap.get(m.conversation_id) || 0)
      );
      setDot(unread);
    }

    await refresh();
    db.channel('global-chat-notifications-' + user.id)
      .on('postgres_changes', {
        event: '*', schema: 'public', table: 'messages'
      }, () => refresh().catch(console.warn))
      .on('postgres_changes', {
        event: '*', schema: 'public', table: 'conversation_reads',
        filter: 'user_id=eq.' + user.id
      }, () => refresh().catch(console.warn))
      .subscribe();
  } catch (error) {
    console.warn('Chat notifications unavailable:', error);
  }
})();
