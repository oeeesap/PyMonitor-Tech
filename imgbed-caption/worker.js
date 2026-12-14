// imgbed-caption v4: links survive a bot swap when the file was posted in a channel/group.
// Link carries chat_id + message_id; if getFile fails with the current BOT_TOKEN
// (e.g. after replacing a banned bot), the Worker copies that channel message
// with the new bot to obtain a fresh file_id, deletes the copy, then streams it.
async function tg(env, method, body) {
  const r = await fetch(`https://api.telegram.org/bot${env.BOT_TOKEN}/${method}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  return r.json().catch(() => null);
}

async function streamFile(env, fileId) {
  const j = await tg(env, 'getFile', { file_id: fileId });
  if (!j?.ok) return null;
  const f = await fetch(`https://api.telegram.org/file/bot${env.BOT_TOKEN}/${j.result.file_path}`);
  if (!f.ok) return null;
  return new Response(f.body, {
    headers: {
      'Content-Type': f.headers.get('Content-Type') || 'image/jpeg',
      'Cache-Control': 'public, max-age=31536000',
    },
  });
}

export default {
  async fetch(req, env) {
    const u = new URL(req.url);
    if (u.pathname.startsWith('/file/')) {
      const fileId = decodeURIComponent(u.pathname.slice(6)).replace(/\.[^.]+$/, '');
      const direct = await streamFile(env, fileId);
      if (direct) return direct;
      // Fallback: recover via the original channel/group message with the current bot.
      const chatId = Number(u.searchParams.get('c'));
      const messageId = Number(u.searchParams.get('m'));
      if (chatId < 0 && messageId > 0) {
        const copy = await tg(env, 'copyMessage', {
          chat_id: chatId,
          from_chat_id: chatId,
          message_id: messageId,
        });
        const msg = copy?.result;
        if (msg) {
          const file = msg.document || msg.video || msg.audio ||
            (msg.photo && msg.photo[msg.photo.length - 1]);
          const recovered = file && await streamFile(env, file.file_id);
          await tg(env, 'deleteMessage', { chat_id: chatId, message_id: msg.message_id }).catch(() => {});
          if (recovered) return recovered;
        }
      }
      return new Response('Image Not Found', { status: 404 });
    }
    if (u.pathname !== '/webhook' || req.method !== 'POST') return new Response('imgbed caption worker ok');
    const update = await req.json().catch(() => ({}));
    const msg = update.channel_post || update.message;
    if (!msg || !(msg.photo || msg.document || msg.video || msg.audio)) return new Response('ok');
    const file = msg.document || msg.video || msg.audio || msg.photo[msg.photo.length - 1];
    const ext = (file.file_name?.split('.').pop()) || 'jpg';
    const link = `${u.origin}/file/${encodeURIComponent(file.file_id)}.${ext}` +
      `?c=${msg.chat.id}&m=${msg.message_id}`;
    await tg(env, 'sendMessage', {
      chat_id: msg.chat.id,
      text: '📥 下载地址：' + link,
      reply_to_message_id: msg.message_id,
      disable_web_page_preview: true,
    }).catch(() => {});
    return new Response('ok');
  },
};
