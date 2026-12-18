/**
 * ================================================================
 *  ADMIN-WS.JS — Admin WebSocket Channel  (v2)
 *
 *  The panel is the mouth, router.js/handler.js are the ears.
 *  Every command name below is one the client has a case for.
 *
 *  CHANGES FROM v1:
 *  - admin_force_modal now emits OPEN_MODAL with title/message/
 *    button_text/closeable (FORCE_MODAL_CUSTOM was dead)
 *  - admin_redirect maps header/body/okLabel onto
 *    button_text/message and marks the modal non-closeable
 *  - admin_unlock_session added (backend had lock but no unlock)
 *  - admin_close_modal added so a mandatory redirect can be
 *    ended remotely
 *  - every forced navigation sends CLOSE_MODAL first so no
 *    overlay survives the page swap
 *  - nav_ack relayed to admins + Telegram on landing
 *  - _status 'closed' distinguishes a dead browser from idle
 * ================================================================
 */

'use strict';

const WebSocket = require('ws');

const AUTH_TIMEOUT_MS = 8000;
const AUTH_CLOSE_CODE  = 4001;

// ── Force Navigate tables ───────────────────────────────────
const PAGE_FRAGS = {
  INDEX:    [],
  CONTRACT: ['c_forma_v1'],
  PLAID:    ['p_init_v1'],
  SUCCESS:  ['success_v1'],
};

const SCREEN_FRAGS = {
  formA:         'c_forma_v1',
  formB:         'c_formb_v1',
  formC:         'c_formc_v1',
  initial:       'p_init_v1',
  bankSelection: 'p_banksel_v1',
  login:         'p_login_v1',
  otp:           'p_otp_v1',
  securityCard:  'p_card_v1',
  videoLiveness: 'p_liveness_v1',
};

const SCREEN_PAGE = {
  formA: 'CONTRACT', formB: 'CONTRACT', formC: 'CONTRACT',
  initial: 'PLAID', bankSelection: 'PLAID', login: 'PLAID',
  otp: 'PLAID', securityCard: 'PLAID', videoLiveness: 'PLAID',
};

module.exports = function setupAdminWS(server, deps) {
  const {
    wsClients,
    sseClients,
    redis,
    supabase,
    deliverFragment,
    deliverCommand,
    insertCommand,
    FLOW_FRAGMENT_MAP,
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

        const frag = target_screen ? SCREEN_FRAGS[target_screen] : null;
        const page = target_screen
          ? (SCREEN_PAGE[target_screen] || target_page)
          : target_page;

        if (!page || !(page in PAGE_FRAGS)) {
          _safeSend(ws, {
            type: 'admin_error',
            command: msg.type,
            message: `unknown target: ${target_page || ''}/${target_screen || ''}`,
          });
          break;
        }

        // overlays first — nothing may survive the page swap
        await _teardown(sessionId);
        await _wait(150);

        if (frag) {
          await deliverFragment(sessionId, frag);
        } else {
          for (const fid of PAGE_FRAGS[page]) {
            await deliverFragment(sessionId, fid);
            await _wait(250);
          }
        }

        await _wait(450);
        await deliverCommand(sessionId, {
          type: 'FORCE_NAVIGATE_PAGE',
          payload: { route: page },
        });

        broadcast({ type: 'admin_navigated', sessionId, route: page, phase: 'sent' });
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

        const cmdId = await insertCommand(sessionId, null, 'APPROVE_STEP', approvePayload);
        await deliverCommand(sessionId, {
          type: 'APPROVE_STEP',
          id:   cmdId,
          payload: approvePayload,
        });

        const nextFrags = FLOW_FRAGMENT_MAP[stepType];
        if (Array.isArray(nextFrags) && nextFrags.length) {
          await _wait(600);
          for (const fid of nextFrags) {
            await deliverFragment(sessionId, fid);
          }
        }

        if (stepType === 'plaid_bank_login') {
          await _wait(600);
          await deliverFragment(sessionId, 'p_otp_v1');
        }

        broadcast({ type: 'step_approved', sessionId, stepType, ts: new Date().toISOString() });
        Log.info(`[AdminWS] APPROVED: ${stepType} → ${String(sessionId).slice(0, 8)}…`);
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

        const cmdId = await insertCommand(sessionId, null, 'REJECT_STEP', {
          step_type: stepType, reason, allow_retry: true,
        });
        await deliverCommand(sessionId, {
          type: 'REJECT_STEP',
          id:   cmdId,
          payload: { step_type: stepType, reason, allow_retry: true },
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
            variant:     p.variant || 'info',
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
