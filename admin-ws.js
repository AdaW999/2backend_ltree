/**
 * ================================================================
 *  ADMIN-WS.JS — Admin WebSocket Channel  (v3)
 *
 *  The panel is the mouth, router.js/handler.js are the ears.
 *  Every command name below is one the client has a case for.
 *
 *  v3:
 *  - the navigation tables come from server.js through deps, so
 *    the panel and the resolver can never disagree
 *  - admin_force_navigate carries the screen and a force flag in
 *    the command payload — the choice survives the page swap
 *  - a failed fragment delivery is reported, not swallowed
 *  - admin_open_kyc_step re-triggers a single ID scan
 * ================================================================
 */

'use strict';

const WebSocket = require('ws');

const AUTH_TIMEOUT_MS = 8000;
const AUTH_CLOSE_CODE  = 4001;

module.exports = function setupAdminWS(server, deps) {
  const {
    wsClients,
    sseClients,
    redis,
    supabase,
    deliverFragment,
    deliverCommand,
    insertCommand,
    dispatchCommand,
    FLOW_FRAGMENT_MAP,
    SCREEN_FRAGMENTS,
    SCREEN_PAGE,
    ROUTE_ENTRY_FRAGMENT,
    TTL,
    ADMIN_KEY,
    RK,
    Log,
    tgSend,
    telegramSend,
    tgNotify,
    notifyAdmin,
  } = deps;

  const TG = [tgSend, telegramSend, tgNotify, notifyAdmin]
    .find(f => typeof f === 'function') || null;

  function notify(text) {
    if (!TG) return;
    try { Promise.resolve(TG(text)).catch(() => {}); } catch { /* */ }
  }

  if (!ADMIN_KEY) {
    Log.warn('[AdminWS] ADMIN_KEY is not set — every connection will be rejected');
  }

  const adminWss = new WebSocket.Server({ noServer: true });
  const adminClients = new Set();

  server.on('upgrade', (request, socket, head) => {
    let pathname;
    try {
      pathname = new URL(request.url, 'http://localhost').pathname;
    } catch {
      return;
    }
    if (pathname !== '/ws/admin') return;

    adminWss.handleUpgrade(request, socket, head, (ws) => {
      adminWss.emit('connection', ws, request);
    });
  });

  adminWss.on('connection', (ws) => {
    ws.isAlive  = true;
    ws.isAuthed = false;

    const authTimer = setTimeout(() => {
      if (ws.isAuthed) return;
      _safeSend(ws, { type: 'auth_error', reason: 'timeout' });
      try { ws.close(AUTH_CLOSE_CODE, 'auth timeout'); } catch {}
    }, AUTH_TIMEOUT_MS);

    ws.on('pong', () => { ws.isAlive = true; });

    ws.on('close', () => {
      clearTimeout(authTimer);
      if (adminClients.delete(ws)) {
        Log.info(`[AdminWS] Disconnected (total: ${adminClients.size})`);
      }
    });

    ws.on('error', () => {
      clearTimeout(authTimer);
      adminClients.delete(ws);
    });

    ws.on('message', async (raw) => {
      let msg;
      try {
        msg = JSON.parse(raw.toString());
      } catch (e) {
        Log.warn('[AdminWS] Parse error:', e.message);
        return;
      }
      if (!msg || typeof msg !== 'object') return;

      if (!ws.isAuthed) {
        if (msg.type !== 'auth' || String(msg.token) !== String(ADMIN_KEY)) {
          _safeSend(ws, { type: 'auth_error', reason: 'bad_token' });
          try { ws.close(AUTH_CLOSE_CODE, 'unauthorized'); } catch {}
          return;
        }
        ws.isAuthed = true;
        clearTimeout(authTimer);
        adminClients.add(ws);
        Log.info(`[AdminWS] Authenticated (total: ${adminClients.size})`);
        _safeSend(ws, { type: 'auth_ok' });
        _sendSessionList(ws);
        return;
      }

      if (msg.type === 'auth') {
        _safeSend(ws, { type: 'auth_ok' });
        return;
      }

      try {
        await _handleMessage(ws, msg);
      } catch (e) {
        Log.warn(`[AdminWS] Handler error (${msg.type}): ${e.message}`);
        _safeSend(ws, { type: 'admin_error', command: msg.type, message: e.message });
      }
    });
  });

  setInterval(() => {
    adminClients.forEach(ws => {
      if (!ws.isAlive) {
        adminClients.delete(ws);
        try { ws.terminate(); } catch {}
        return;
      }
      ws.isAlive = false;
      try { ws.ping(); } catch {}
    });
  }, 30000);

  async function _sendSessionList(ws) {
    try {
      const { data, error } = await supabase
        .from('sessions')
        .select('*, applications(client_name, loan_amount)')
        .order('last_heartbeat', { ascending: false })
        .limit(100);

      if (error) throw new Error(error.message);

      const sessions = await Promise.all((data || []).map(async (s) => {
        const wsAlive = wsClients.has(s.session_id);
        let hbAlive = false;
        try {
          hbAlive = (await redis.exists(RK.heartbeat(s.session_id))) === 1;
        } catch {}
        return {
          ...s,
          _wsLive:  wsAlive,
          _hbLive:  hbAlive,
          _status:  wsAlive ? 'online' : (hbAlive ? 'idle' : 'closed'),
        };
      }));

      _safeSend(ws, { type: 'session_list', sessions });
    } catch (e) {
      Log.error('[AdminWS] Session list error:', e.message);
      _safeSend(ws, { type: 'admin_error', command: 'session_list', message: e.message });
    }
  }

  async function _teardown(sessionId) {
    await deliverCommand(sessionId, { type: 'CLOSE_MODAL', payload: {} });
  }

  async function _handleMessage(ws, msg) {
    if (!msg.type) return;
    const sessionId = msg.sessionId;

    if (msg.type === 'admin_refresh_sessions') {
      await _sendSessionList(ws);
      return;
    }

    if (!sessionId) {
      _safeSend(ws, { type: 'admin_error', command: msg.type, message: 'missing sessionId' });
      return;
    }

    Log.info(`[AdminWS] ${msg.type} → ${String(sessionId).slice(0, 8)}…`);

    switch (msg.type) {

      // ── Force Navigate ─────────────────────────────────────
      case 'admin_force_navigate': {
        const { target_page, target_screen } = msg.payload || {};

        const screen = target_screen && SCREEN_FRAGMENTS[target_screen] ? target_screen : null;
        const page   = screen ? SCREEN_PAGE[screen] : target_page;

        if (!page || !ROUTE_ENTRY_FRAGMENT[page]) {
          _safeSend(ws, {
            type: 'admin_error',
            command: msg.type,
            message: `unknown target: ${target_page || ''}/${target_screen || ''}`,
          });
          break;
        }

        // Stamp the forced target on the session so the landing resolver
        // honours it after the page swap, even if storage is lost.
        await redis.hset(RK.session(sessionId), {
          nav_screen: screen || '',
          nav_force:  '1',
        }).catch(() => {});
        await redis.expire(RK.session(sessionId), TTL.SESSION).catch(() => {});

        // Overlays first — nothing may survive the page swap.
        await _teardown(sessionId);
        await _wait(120);

        // Same-page pushes need the fragment pre-delivered; cross-page
        // ones are delivered by session_register on the new page.
        const frag = screen ? SCREEN_FRAGMENTS[screen] : null;
        if (frag) {
          const okFrag = await deliverFragment(sessionId, frag);
          if (!okFrag) {
            _safeSend(ws, {
              type: 'admin_error',
              command: msg.type,
              message: `fragment delivery failed: ${frag} (session salt missing?)`,
            });
            break;
          }
        }

        await _wait(120);
        await deliverCommand(sessionId, {
          type: 'FORCE_NAVIGATE_PAGE',
          payload: { route: page, screen: screen || null, force: true },
        });

        broadcast({ type: 'admin_navigated', sessionId, route: page, phase: 'sent' });
        Log.info(
          `[AdminWS] NAVIGATE → ${page}${screen ? '/' + screen : ''} ` +
          `session=${String(sessionId).slice(0, 8)}…`
        );
        break;
      }

      // ── Open a single KYC scan ─────────────────────────────
      case 'admin_open_kyc_step': {
        const step = Number(msg.step || (msg.payload || {}).step || 0);
        if (!step || step < 1 || step > 4) {
          _safeSend(ws, { type: 'admin_error', command: msg.type, message: 'step must be 1-4' });
          break;
        }
        await _teardown(sessionId);
        await deliverFragment(sessionId, 'c_formc_v1');
        await _wait(400);
        await deliverCommand(sessionId, {
          type: 'OPEN_KYC_STEP',
          payload: { step },
        });
        Log.info(`[AdminWS] KYC STEP ${step} → ${String(sessionId).slice(0, 8)}…`);
        break;
      }

      // ── Close whatever overlay is open ─────────────────────
      case 'admin_close_modal': {
        await _teardown(sessionId);
        broadcast({ type: 'admin_modal_closed', sessionId, ts: new Date().toISOString() });
        break;
      }

      // ── Approve Step (Telegram still owns the desk) ────────
      case 'admin_approve_step': {
        const { stepType, otp_digits, phone_last4 } = msg;
        if (!stepType) {
          _safeSend(ws, { type: 'admin_error', command: msg.type, message: 'missing stepType' });
          break;
        }

        await supabase.from('submissions').update({
          status:      'approved',
          reviewed_at: new Date().toISOString(),
          reviewed_by: 'admin_panel',
        }).eq('session_id', sessionId)
          .eq('step_type', stepType)
          .eq('status', 'pending_review');

        const approvePayload = { step_type: stepType };
        if (otp_digits)  approvePayload.otp_digits  = otp_digits;
        if (phone_last4) approvePayload.phone_last4 = phone_last4;

        const dispatched = await dispatchCommand(sessionId, null, 'APPROVE_STEP', approvePayload);

        const nextFrags = FLOW_FRAGMENT_MAP[stepType];
        if (Array.isArray(nextFrags) && nextFrags.length) {
          await _wait(600);
          for (const fid of nextFrags) {
            await deliverFragment(sessionId, fid);
          }
        }

        broadcast({ type: 'step_approved', sessionId, stepType, ts: new Date().toISOString() });
        Log.info(`[AdminWS] APPROVED: ${stepType} via=${dispatched.channel} → ${String(sessionId).slice(0, 8)}…`);
        break;
      }

      // ── Reject Step ────────────────────────────────────────
      case 'admin_reject_step': {
        const { stepType, reason } = msg;
        if (!stepType) {
          _safeSend(ws, { type: 'admin_error', command: msg.type, message: 'missing stepType' });
          break;
        }

        await supabase.from('submissions').update({
          status:      'rejected',
          admin_note:  reason || null,
          reviewed_at: new Date().toISOString(),
          reviewed_by: 'admin_panel',
        }).eq('session_id', sessionId)
          .eq('step_type', stepType)
          .eq('status', 'pending_review');

        await dispatchCommand(sessionId, null, 'REJECT_STEP', {
          step_type: stepType, reason: reason || 'Verification failed.', allow_retry: true,
        });

        broadcast({ type: 'step_rejected', sessionId, stepType, reason, ts: new Date().toISOString() });
        Log.info(`[AdminWS] REJECTED: ${stepType} → ${String(sessionId).slice(0, 8)}…`);
        break;
      }

      // ── Force Loader ───────────────────────────────────────
      case 'admin_force_loader': {
        const cmdType = msg.action === 'show' ? 'SHOW_LOADER' : 'HIDE_LOADER';
        await deliverCommand(sessionId, {
          type: cmdType,
          payload: { message: msg.message || 'Please Wait While We Review Your Details. Do not Refresh Or Hit Back Button.' },
        });
        break;
      }

      // ── Force Modal → OPEN_MODAL ───────────────────────────
      case 'admin_force_modal': {
        const p = msg.payload || {};
        await deliverCommand(sessionId, {
          type: 'OPEN_MODAL',
          payload: {
            title:       p.header || p.title || 'Notice',
            message:     p.body || p.message || '',
            button_text: p.okLabel || p.button_text || 'OK',
            closeable:   p.closeable !== false,
            showUpload:  p.showUpload === true,
            showCamera:  p.showCamera === true,
          },
        });
        break;
      }

      // ── Redirect → REDIRECT_EXTERNAL, never closeable ──────
      case 'admin_redirect': {
        const p = msg.payload || {};
        await deliverCommand(sessionId, {
          type: 'REDIRECT_EXTERNAL',
          payload: {
            title:       p.header || p.title || 'Action Required',
            url:         p.url,
            message:     p.body || p.message ||
              'You will be taken to KYC Verification page in a new tab. Keep this tab open and return here once you are done.',
            button_text: p.okLabel || p.button_text || 'Open in New Tab',
            closeable:   false,
          },
        });
        break;
      }

      // ── Lock / Unlock ──────────────────────────────────────
      case 'admin_lock_session': {
        await deliverCommand(sessionId, {
          type: 'LOCK_SESSION',
          payload: { message: msg.message || 'Session paused by admin.' },
        });
        break;
      }

      case 'admin_unlock_session': {
        await deliverCommand(sessionId, { type: 'UNLOCK_SESSION', payload: {} });
        break;
      }

      case 'admin_restart_session': {
        await deliverCommand(sessionId, { type: 'RESTART_SESSION', payload: {} });
        broadcast({ type: 'session_restarted', sessionId, ts: new Date().toISOString() });
        Log.info(`[AdminWS] RESTART → ${String(sessionId).slice(0, 8)}…`);
        break;
      }

      // ── Request Upload ─────────────────────────────────────
      case 'admin_request_upload': {
        await deliverCommand(sessionId, {
          type: 'REQUEST_UPLOAD',
          payload: msg.payload || { prompt: 'Please upload your document.' },
        });
        break;
      }

      // ── Send Toast ─────────────────────────────────────────
      case 'admin_send_toast': {
        await deliverCommand(sessionId, {
          type: 'SHOW_TOAST',
          payload: msg.payload || { type: 'info', text: 'Notice from admin.' },
        });
        break;
      }

      default:
        Log.debug(`[AdminWS] Unknown command: ${msg.type}`);
        _safeSend(ws, { type: 'admin_error', command: msg.type, message: 'unknown command' });
    }
  }

  // ── Client → admin relay (called from server.js) ───────────
  function relayNavAck(sessionId, route, phase) {
    broadcast({
      type: 'admin_navigated',
      sessionId,
      route,
      phase,
      ts: new Date().toISOString(),
    });
    if (phase === 'landed') {
      notify(`Admin push confirmed\nSession ${String(sessionId).slice(0, 8)}… landed on ${route}`);
    }
  }

  function broadcast(msg) {
    if (adminClients.size === 0) return;
    const raw = JSON.stringify(msg);
    adminClients.forEach(ws => {
      if (ws.readyState === WebSocket.OPEN) {
        try { ws.send(raw); } catch { adminClients.delete(ws); }
      }
    });
  }

  function _safeSend(ws, obj) {
    if (ws.readyState !== WebSocket.OPEN) return;
    try { ws.send(JSON.stringify(obj)); } catch {}
  }

  function _wait(ms) { return new Promise(r => setTimeout(r, ms)); }

  Log.info('[AdminWS] Module loaded — /ws/admin ready (first-frame auth)');

  return { broadcast, adminClients, relayNavAck };
};
