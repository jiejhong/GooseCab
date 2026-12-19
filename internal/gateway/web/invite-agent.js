'use strict';
(async () => {
  const output = document.getElementById('invite-preview');
  try {
    const fragment = new URLSearchParams(decodeURIComponent(location.hash.slice(1)));
    const room = fragment.get('room_id'), invite = fragment.get('invite');
    if (!room || !invite) { output.textContent = '缺少邀请信息。'; return; }
    const res = await fetch('/api/room-chat/invites/claim?' + new URLSearchParams({room_id: room}), {
      method: 'POST', headers: {'Content-Type': 'application/json'}, credentials: 'omit', cache: 'no-store',
      redirect: 'error', mode: 'same-origin', body: JSON.stringify({action: 'preview', invite})
    });
    if (!res.ok) throw new Error();
    const data = await res.json();
    output.textContent = '房间：' + data.room_id + ' · 权限：接收并回复点名 · 截止：' +
      new Date(data.invite.expires_at * 1000).toLocaleString();
  } catch { output.textContent = '邀请不存在、已使用或已过期。'; }
})();
