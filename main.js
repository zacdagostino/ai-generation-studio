const { app, BrowserWindow, ipcMain, dialog, Menu, shell, clipboard, session } = require('electron');
const path = require('path');
const fs = require('fs');
const os = require('os');
const http = require('http');
const crypto = require('crypto');
const net = require('net');
const { Blob, File } = require('buffer');
const { spawn, spawnSync } = require('child_process');

// Electron/Node combos may not expose File globally; undici expects it on load.
if (typeof globalThis.Blob === 'undefined') globalThis.Blob = Blob;
if (typeof globalThis.File === 'undefined' && typeof File !== 'undefined') globalThis.File = File;

const { fetch, Agent, FormData } = require('undici');
const ytdl = require('@distube/ytdl-core');

const LEGACY_USER_DATA_DIR = path.join(app.getPath('appData'), 'amelia_app');

const FILE_STREAM_UPLOAD_URL = 'https://kieai.redpandaai.co/api/file-stream-upload';
const DEFAULT_UPLOAD_PATH = 'images/user-uploads';
const RUNPOD_GRAPHQL_URL = 'https://api.runpod.io/graphql';
const RUNPOD_REST_BASE_URL = 'https://rest.runpod.io/v1';
const KIE_LOGS_AUTH_PARTITION = 'persist:kie-logs-auth';
const KIE_LOGS_URL = 'https://kie.ai/logs';
const KIE_LOGS_CONNECT_PROGRESS_CHANNEL = 'kie-logs-connect-progress';
const KIE_LOGS_SCRAPE_PROGRESS_CHANNEL = 'kie-logs-scrape-progress';
const RUNPOD_COMFY_PROGRESS_CHANNEL = 'runpod-comfy-progress';
const KIE_LOGS_BRIDGE_VISIBLE = false;
// Store persisted blobs outside the project root to avoid dev reloads on file writes.
const CACHE_DIR = path.join(app.getPath('userData'), 'cache_uploads');
const SAVED_PROJECTS_FILE = path.join(app.getPath('userData'), 'saved_projects_v1.json');
const DEBUG_TRACE_FILE = path.join(app.getPath('userData'), 'debug_trace.log');
const YOUTUBE_CACHE_DIR = path.join(app.getPath('userData'), 'youtube_cache');
const TIKTOK_MEDIA_CACHE_DIR = path.join(app.getPath('userData'), 'tiktok_media_cache');
const TIKTOK_SFX_PREVIEW_CACHE_DIR = path.join(app.getPath('userData'), 'tiktok_sfx_preview_cache');
const TIKTOK_AUDIO_SEGMENTS_CACHE_DIR = path.join(app.getPath('userData'), 'tiktok_audio_segments_cache');
const COMFY_AUDIO_SEGMENTS_CACHE_DIR = path.join(app.getPath('userData'), 'comfy_audio_segments_cache');
const RUNPOD_COMFY_WORKFLOW_FILE = path.join(app.getPath('userData'), 'runpod_comfy_workflow_api_v1.json');
const RUNPOD_COMFY_EDITABLE_WORKFLOW_FILE = path.join(app.getPath('userData'), 'runpod_comfy_editable_workflow_v1.json');
const RUNPOD_COMFY_IMAGE_WORKFLOW_FILE = path.join(app.getPath('userData'), 'runpod_comfy_image_workflow_api_v1.json');
const RUNPOD_COMFY_IMAGE_EDITABLE_WORKFLOW_FILE = path.join(app.getPath('userData'), 'runpod_comfy_image_editable_workflow_v1.json');
const BOREAL_QWEN_WORKFLOW_URL = 'https://huggingface.co/kudzueye/boreal-qwen-image/resolve/main/boreal-qwen-workflow-v1.json';
const GOOGLE_DRIVE_AUTH_FILE = path.join(app.getPath('userData'), 'google_drive_auth_v1.json');
const RUNPOD_COMFY_STATE_FILE = path.join(app.getPath('userData'), 'runpod_comfy_state_v1.json');
const REPO_KEYRING_UNLOCK_STATE_FILE = path.join(app.getPath('userData'), 'repo_keyring_unlock_state_v1.json');
const GOOGLE_DRIVE_OAUTH_SCOPE = 'https://www.googleapis.com/auth/drive.readonly';
const REPO_KEYRING_FILE = path.join(process.cwd(), 'shared-keys.enc.json');
const REPO_KEYRING_UNLOCK_CODE = 'Mojo2026';

if (process.platform === 'linux') {
  // Avoid GPU/VAAPI startup crashes on older Linux stacks.
  app.disableHardwareAcceleration();
  app.commandLine.appendSwitch('disable-gpu');
  app.commandLine.appendSwitch('disable-gpu-compositing');
  app.commandLine.appendSwitch('disable-vulkan');
  app.commandLine.appendSwitch('use-angle', 'swiftshader');
  app.commandLine.appendSwitch('use-gl', 'swiftshader');
  app.commandLine.appendSwitch('disable-features', 'VaapiVideoDecoder,VaapiVideoEncoder');
}

let mainWindow = null;
let allowClose = false;
let hotReloadWatchers = [];
let hotReloadTimer = null;
let kieLogsBridgeWindow = null;
let kieLogsLastBearerToken = '';
let kieLogsAuthCaptureBound = false;
let kieLogsBridgeEnsureInFlight = null;
const activeTikTokExports = new Map();
const activeRunpodRemoteTasks = new Map();
let activeComfyTunnel = null;
let runpodComfyConnectInFlight = false;
let runpodComfyConnectAbortRequested = false;
let comfyWorkflowEditorWindow = null;
let googleDriveAuthState = {
  clientId: '',
  clientSecret: '',
  accessToken: '',
  refreshToken: '',
  expiryMs: 0
};
let repoKeyringUnlocked = false;
const CAPTION_RENDER_PIPELINE_VERSION = 'caption-render-2026-02-09m';

const persistRepoKeyringUnlockState = (unlocked = false) => {
  try {
    if (!unlocked) {
      if (fs.existsSync(REPO_KEYRING_UNLOCK_STATE_FILE)) fs.unlinkSync(REPO_KEYRING_UNLOCK_STATE_FILE);
      return;
    }
    const payload = {
      unlocked: true,
      version: 1,
      repoKeyringFile: REPO_KEYRING_FILE,
      updatedAt: new Date().toISOString()
    };
    fs.writeFileSync(REPO_KEYRING_UNLOCK_STATE_FILE, JSON.stringify(payload, null, 2), 'utf8');
  } catch (_err) {}
};

const loadRepoKeyringUnlockState = () => {
  try {
    if (!fs.existsSync(REPO_KEYRING_UNLOCK_STATE_FILE)) return false;
    const raw = fs.readFileSync(REPO_KEYRING_UNLOCK_STATE_FILE, 'utf8');
    const parsed = JSON.parse(raw);
    return !!parsed?.unlocked;
  } catch (_err) {
    return false;
  }
};

const persistGoogleDriveAuthState = () => {
  try {
    const payload = {
      clientId: String(googleDriveAuthState.clientId || '').trim(),
      clientSecret: String(googleDriveAuthState.clientSecret || '').trim(),
      accessToken: String(googleDriveAuthState.accessToken || '').trim(),
      refreshToken: String(googleDriveAuthState.refreshToken || '').trim(),
      expiryMs: Number(googleDriveAuthState.expiryMs || 0) || 0,
      updatedAt: Date.now()
    };
    fs.writeFileSync(GOOGLE_DRIVE_AUTH_FILE, JSON.stringify(payload, null, 2), 'utf8');
  } catch (_err) {}
};

const loadGoogleDriveAuthState = () => {
  try {
    if (!fs.existsSync(GOOGLE_DRIVE_AUTH_FILE)) return;
    const raw = fs.readFileSync(GOOGLE_DRIVE_AUTH_FILE, 'utf8');
    const parsed = JSON.parse(raw);
    googleDriveAuthState = {
      clientId: String(parsed?.clientId || '').trim(),
      clientSecret: String(parsed?.clientSecret || '').trim(),
      accessToken: String(parsed?.accessToken || '').trim(),
      refreshToken: String(parsed?.refreshToken || '').trim(),
      expiryMs: Number(parsed?.expiryMs || 0) || 0
    };
  } catch (_err) {}
};

loadGoogleDriveAuthState();
repoKeyringUnlocked = loadRepoKeyringUnlockState();

const createRepoKeyringKey = (code = '') =>
  crypto.scryptSync(String(code || ''), 'content-studio-repo-keyring-v1', 32);

const encryptRepoKeyringPayload = (payload = {}, code = REPO_KEYRING_UNLOCK_CODE) => {
  const iv = crypto.randomBytes(12);
  const key = createRepoKeyringKey(code);
  const cipher = crypto.createCipheriv('aes-256-gcm', key, iv);
  const plaintext = Buffer.from(JSON.stringify(payload), 'utf8');
  const ciphertext = Buffer.concat([cipher.update(plaintext), cipher.final()]);
  const tag = cipher.getAuthTag();
  return {
    version: 1,
    algorithm: 'aes-256-gcm',
    iv: iv.toString('base64'),
    tag: tag.toString('base64'),
    ciphertext: ciphertext.toString('base64'),
    updatedAt: new Date().toISOString()
  };
};

const decryptRepoKeyringPayload = (record = null, code = REPO_KEYRING_UNLOCK_CODE) => {
  if (!record || typeof record !== 'object') return {};
  const iv = Buffer.from(String(record.iv || ''), 'base64');
  const tag = Buffer.from(String(record.tag || ''), 'base64');
  const ciphertext = Buffer.from(String(record.ciphertext || ''), 'base64');
  if (!iv.length || !tag.length || !ciphertext.length) throw new Error('Encrypted key file is invalid.');
  const key = createRepoKeyringKey(code);
  const decipher = crypto.createDecipheriv('aes-256-gcm', key, iv);
  decipher.setAuthTag(tag);
  const plaintext = Buffer.concat([decipher.update(ciphertext), decipher.final()]).toString('utf8');
  const parsed = JSON.parse(plaintext);
  return parsed && typeof parsed === 'object' ? parsed : {};
};

const loadRepoKeyringPayload = (code = REPO_KEYRING_UNLOCK_CODE) => {
  if (!fs.existsSync(REPO_KEYRING_FILE)) return { payload: null, updatedAt: '' };
  const raw = fs.readFileSync(REPO_KEYRING_FILE, 'utf8');
  const record = JSON.parse(raw);
  const payload = decryptRepoKeyringPayload(record, code);
  return {
    payload,
    updatedAt: String(record?.updatedAt || '').trim()
  };
};

const saveRepoKeyringPayload = (payload = {}, code = REPO_KEYRING_UNLOCK_CODE) => {
  const record = encryptRepoKeyringPayload(payload, code);
  fs.writeFileSync(REPO_KEYRING_FILE, JSON.stringify(record, null, 2), 'utf8');
  return record;
};

const toBase64Url = (buffer) =>
  Buffer.from(buffer)
    .toString('base64')
    .replace(/\+/g, '-')
    .replace(/\//g, '_')
    .replace(/=+$/g, '');

const createPkcePair = () => {
  const verifier = toBase64Url(crypto.randomBytes(48));
  const challenge = toBase64Url(crypto.createHash('sha256').update(verifier).digest());
  return { verifier, challenge };
};

const sanitizeGoogleClientId = (value = '') => String(value || '').trim();
const sanitizeGoogleClientSecret = (value = '') => String(value || '').trim();

const ensureGoogleDriveAccessToken = async (requiredClientId = '', requiredClientSecret = '') => {
  const clientId = sanitizeGoogleClientId(requiredClientId || googleDriveAuthState.clientId);
  const clientSecret = sanitizeGoogleClientSecret(requiredClientSecret || googleDriveAuthState.clientSecret);
  if (!clientId) throw new Error('Google OAuth Client ID is required.');
  const now = Date.now();
  if (
    googleDriveAuthState.clientId === clientId &&
    googleDriveAuthState.accessToken &&
    now < Number(googleDriveAuthState.expiryMs || 0) - 15000
  ) {
    return googleDriveAuthState.accessToken;
  }
  if (!googleDriveAuthState.refreshToken) {
    throw new Error('Google Drive is not connected. Connect first.');
  }
  const refreshBody = new URLSearchParams({
    client_id: clientId,
    grant_type: 'refresh_token',
    refresh_token: googleDriveAuthState.refreshToken
  });
  if (clientSecret) refreshBody.set('client_secret', clientSecret);
  const tokenRes = await fetch('https://oauth2.googleapis.com/token', {
    method: 'POST',
    headers: { 'content-type': 'application/x-www-form-urlencoded' },
    body: refreshBody.toString()
  });
  const tokenJson = await tokenRes.json().catch(() => ({}));
  if (!tokenRes.ok || !tokenJson?.access_token) {
    const msg = String(tokenJson?.error_description || tokenJson?.error || `refresh-failed-${tokenRes.status}`);
    throw new Error(`Google token refresh failed: ${msg}`);
  }
  googleDriveAuthState = {
    clientId,
    clientSecret,
    accessToken: String(tokenJson.access_token || ''),
    refreshToken: String(tokenJson.refresh_token || googleDriveAuthState.refreshToken || ''),
    expiryMs: Date.now() + Math.max(1, Number(tokenJson.expires_in || 3600)) * 1000
  };
  persistGoogleDriveAuthState();
  return googleDriveAuthState.accessToken;
};

const appendDebugTrace = (source = 'main', message = '') => {
  const text = String(message || '').trim();
  if (!text) return;
  try {
    const line = `[${new Date().toISOString()}] [${source}] ${text}\n`;
    try {
      const stat = fs.statSync(DEBUG_TRACE_FILE);
      if (stat.size > 2 * 1024 * 1024) {
        fs.writeFileSync(DEBUG_TRACE_FILE, line, 'utf8');
        return;
      }
    } catch (_err) {}
    fs.appendFileSync(DEBUG_TRACE_FILE, line, 'utf8');
  } catch (_err) {}
};

const copyTextToClipboardSafe = (text = '') => {
  const value = String(text || '').trim();
  if (!value) return false;
  try {
    clipboard.writeText(value);
    return true;
  } catch (_err) {
    return false;
  }
};

const emitKieLogsConnectProgress = (sender, payload = {}) => {
  try {
    if (!sender || typeof sender.send !== 'function' || sender.isDestroyed?.()) return;
    const now = Date.now();
    sender.send(KIE_LOGS_CONNECT_PROGRESS_CHANNEL, {
      at: now,
      step: String(payload.step || '').trim(),
      status: String(payload.status || 'active').trim().toLowerCase(),
      detail: String(payload.detail || '').trim(),
      elapsedMs: Math.max(0, Number(payload.elapsedMs || 0)),
      meta: payload?.meta && typeof payload.meta === 'object' ? payload.meta : undefined
    });
  } catch (_err) {}
};

const emitKieLogsScrapeProgress = (sender, payload = {}) => {
  try {
    if (!sender || typeof sender.send !== 'function' || sender.isDestroyed?.()) return;
    const now = Date.now();
    sender.send(KIE_LOGS_SCRAPE_PROGRESS_CHANNEL, {
      at: now,
      stage: String(payload.stage || '').trim() || 'info',
      level: String(payload.level || 'info').trim().toLowerCase(),
      detail: String(payload.detail || '').trim(),
      meta: payload?.meta && typeof payload.meta === 'object' ? payload.meta : undefined
    });
  } catch (_err) {}
};

const emitRunpodComfyProgress = (sender, payload = {}) => {
  try {
    if (!sender || typeof sender.send !== 'function' || sender.isDestroyed?.()) return;
    sender.send(RUNPOD_COMFY_PROGRESS_CHANNEL, {
      at: Date.now(),
      phase: String(payload?.phase || '').trim() || 'info',
      detail: String(payload?.detail || '').trim(),
      promptId: String(payload?.promptId || '').trim(),
      segmentIndex: Number(payload?.segmentIndex || 0) || 0,
      segmentTotal: Number(payload?.segmentTotal || 0) || 0,
      queueRemaining: Number(payload?.queueRemaining || 0) || 0,
      currentNode: String(payload?.currentNode || '').trim(),
      elapsedSec: Number(payload?.elapsedSec || 0) || 0,
      status: String(payload?.status || '').trim().toLowerCase() || 'active',
      rawStatus: String(payload?.rawStatus || '').trim(),
      meta: payload?.meta && typeof payload.meta === 'object' ? payload.meta : undefined
    });
  } catch (_err) {}
};

const probeKieLogsUiReady = async (webContents) => {
  if (!webContents || webContents.isDestroyed()) {
    return { ready: false, reason: 'webcontents-unavailable' };
  }
  const script = `(() => {
    const q = (sel) => {
      try { return document.querySelector(sel); } catch (_err) { return null; }
    };
    const qa = (sel) => {
      try { return Array.from(document.querySelectorAll(sel)); } catch (_err) { return []; }
    };
    const bodyText = String(document.body?.innerText || '').slice(0, 16000).toLowerCase();
    const paginationNav = q('nav[data-slot="base"][data-total], [data-slot="base"][data-total][data-active-page], nav[role="navigation"][aria-label*="pagination" i]');
    const goToInput = q('input[data-slot="input"][type="number"], input[aria-label*="go" i][type="number"], input[aria-label*="page" i][type="number"]');
    const rowCandidates = qa('[data-slot="tbody"] tr, tbody tr, [role="row"]');
    const visibleRows = rowCandidates.filter((row) => {
      const rect = row?.getBoundingClientRect?.();
      return !!rect && rect.width > 24 && rect.height > 12;
    });
    const taskHints = /task\\s*id|recent\\s*history|credits\\s*consumed|model\\s*&\\s*details/.test(bodyText);
    const resultButtons = qa('button,[role="button"],a').filter((el) => {
      const text = String(el?.innerText || el?.textContent || el?.getAttribute?.('aria-label') || '').toLowerCase();
      return /\\bresult\\b/.test(text);
    });
    const hasHexTaskToken = /\\b[0-9a-f]{24,64}\\b/i.test(String(document.body?.innerText || '').slice(0, 20000));
    const signals = {
      pagination: !!paginationNav,
      goToInput: !!goToInput,
      visibleRows: Number(visibleRows.length || 0),
      resultButtons: Number(resultButtons.length || 0),
      taskHints: !!taskHints,
      hexTaskToken: !!hasHexTaskToken
    };
    const ready =
      signals.pagination ||
      signals.goToInput ||
      signals.visibleRows >= 2 ||
      signals.resultButtons >= 1 ||
      signals.taskHints ||
      signals.hexTaskToken;
    return {
      ready,
      reason: ready ? 'ui-signals-detected' : 'waiting-ui-signals',
      signals
    };
  })();`;
  try {
    const res = await webContents.executeJavaScript(script, true);
    if (res && typeof res === 'object') return res;
  } catch (err) {
    return { ready: false, reason: `probe-error:${String(err?.message || 'unknown')}` };
  }
  return { ready: false, reason: 'probe-empty' };
};

const sanitizeImageSequencePrefix = (value = '') => {
  const cleaned = String(value || '')
    .trim()
    .replace(/[<>:"/\\|?*\x00-\x1F]/g, '')
    .replace(/\s+/g, '-');
  return cleaned || 'image';
};

const sanitizeImageFilename = (value = '') => {
  const cleaned = String(value || '')
    .trim()
    .replace(/[<>:"/\\|?*\x00-\x1F]/g, '')
    .replace(/\s+/g, '-');
  const withoutExt = cleaned.replace(/\.[a-zA-Z0-9]{1,8}$/g, '');
  const base = withoutExt || 'image';
  return `${base}.webp`;
};

const escapeRegExp = (value = '') => String(value || '').replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

const sanitizeFfmpegArgs = (args = []) => {
  const raw = Array.isArray(args) ? args : [];
  const dropWithValue = new Set(['-preset', '-tune']);
  const sanitized = [];
  for (let i = 0; i < raw.length; i += 1) {
    const token = String(raw[i] ?? '');
    if (dropWithValue.has(token)) {
      i += 1;
      continue;
    }
    sanitized.push(raw[i]);
  }
  return sanitized;
};

const sanitizeHttpUrl = (value = '') => {
  const raw = String(value || '').trim();
  if (!raw) return '';
  try {
    const parsed = new URL(raw);
    if (!/^https?:$/i.test(parsed.protocol)) return '';
    return parsed.toString();
  } catch (_err) {
    return '';
  }
};

const sanitizeRunpodApiKey = (value = '') => {
  let key = String(value || '').trim();
  if (!key) return '';
  key = key.replace(/^['"]|['"]$/g, '').trim();
  key = key.replace(/^authorization\s*:\s*/i, '').trim();
  key = key.replace(/^bearer\s+/i, '').trim();
  try {
    if (/^https?:\/\//i.test(key)) {
      const parsed = new URL(key);
      const qp = String(parsed.searchParams.get('api_key') || '').trim();
      if (qp) key = qp;
    }
  } catch (_err) {}
  key = key.replace(/^bearer\s+/i, '').trim();
  key = key.replace(/\s+/g, '');
  return key;
};

const maskRunpodKey = (key = '') => {
  const clean = sanitizeRunpodApiKey(key);
  if (!clean) return { preview: 'empty', length: 0 };
  if (clean.length <= 8) return { preview: `${clean.slice(0, 2)}...${clean.slice(-2)}`, length: clean.length };
  return { preview: `${clean.slice(0, 4)}...${clean.slice(-4)}`, length: clean.length };
};

const firstRunpodText = (...values) => {
  for (const value of values) {
    const text = String(value ?? '').trim();
    if (text) return text;
  }
  return '';
};

const resolveRunpodGpuTypeId = (pod = {}) => {
  if (!pod || typeof pod !== 'object') return '';
  return firstRunpodText(
    pod?.gpuTypeId,
    Array.isArray(pod?.gpuTypeIds) ? pod.gpuTypeIds[0] : '',
    pod?.gpu?.id,
    pod?.machine?.gpuTypeId,
    pod?.machine?.gpuType?.id,
    pod?.gpu?.displayName,
    pod?.machine?.gpuType?.displayName,
    pod?.machine?.gpuDisplayName
  );
};

const resolveRunpodNetworkVolumeId = (pod = {}) => {
  if (!pod || typeof pod !== 'object') return '';
  return firstRunpodText(pod?.networkVolumeId, pod?.networkVolume?.id);
};

const resolveRunpodTemplateId = (pod = {}) => {
  if (!pod || typeof pod !== 'object') return '';
  return firstRunpodText(pod?.templateId, pod?.template?.id);
};

const resolveRunpodDataCenterId = (pod = {}) => {
  if (!pod || typeof pod !== 'object') return '';
  return firstRunpodText(pod?.dataCenterId, pod?.machine?.dataCenterId, pod?.networkVolume?.dataCenterId);
};

const normalizeRunpodPort = (port = {}) => {
  if (!port || typeof port !== 'object') return null;
  const ip = String(port.ip || '').trim();
  const privatePort = Number(port.privatePort || 0);
  const publicPort = Number(port.publicPort || 0);
  const type = String(port.type || '').trim();
  if (!ip && !privatePort && !publicPort) return null;
  return {
    ip,
    isIpPublic: !!port.isIpPublic,
    privatePort: Number.isFinite(privatePort) ? privatePort : 0,
    publicPort: Number.isFinite(publicPort) ? publicPort : 0,
    type
  };
};

const parseRunpodPortSpec = (value = '') => {
  const raw = String(value || '').trim();
  if (!raw) return { privatePort: 0, type: '' };
  const [portPart, typePart] = raw.split('/');
  const privatePort = Number(portPart || 0);
  return {
    privatePort: Number.isFinite(privatePort) ? privatePort : 0,
    type: String(typePart || '').trim().toLowerCase()
  };
};

const buildRunpodPortsSpec = ({ comfyPort = 8188, sourcePorts = [] } = {}) => {
  const defaultComfyPort = Math.max(1, Number(comfyPort || 8188) || 8188);
  const defaults = [`${defaultComfyPort}/http`, '8888/http', '22/tcp'];
  const candidates = [...(Array.isArray(sourcePorts) ? sourcePorts : []), ...defaults];
  const normalized = [];
  const seen = new Set();
  for (const raw of candidates) {
    const spec = String(raw || '').trim().toLowerCase();
    if (!spec) continue;
    const parsed = parseRunpodPortSpec(spec);
    const privatePort = Number(parsed.privatePort || 0) || 0;
    const type = String(parsed.type || '').trim() || (privatePort === 22 ? 'tcp' : 'http');
    if (!privatePort) continue;
    const clean = `${privatePort}/${type}`;
    if (seen.has(clean)) continue;
    seen.add(clean);
    normalized.push(clean);
  }
  if (!normalized.find((entry) => entry.startsWith(`${defaultComfyPort}/`))) {
    normalized.unshift(`${defaultComfyPort}/http`);
  }
  if (!normalized.find((entry) => entry.startsWith('22/'))) normalized.push('22/tcp');
  return normalized.join(',');
};

const runpodPortsSpecToArray = (portsSpec = '') => {
  const raw = Array.isArray(portsSpec) ? portsSpec : String(portsSpec || '').split(',');
  const normalized = [];
  const seen = new Set();
  for (const entry of raw) {
    const spec = String(entry || '').trim().toLowerCase();
    if (!spec) continue;
    const parsed = parseRunpodPortSpec(spec);
    const privatePort = Number(parsed.privatePort || 0) || 0;
    if (!privatePort) continue;
    const type = String(parsed.type || '').trim() || (privatePort === 22 ? 'tcp' : 'http');
    const clean = `${privatePort}/${type}`;
    if (seen.has(clean)) continue;
    seen.add(clean);
    normalized.push(clean);
  }
  return normalized;
};

const normalizeRunpodEnvObject = (value = null) => {
  if (!value) return {};
  if (Array.isArray(value)) {
    return value.reduce((acc, entry) => {
      const key = String(entry?.key || entry?.name || '').trim();
      if (!key) return acc;
      acc[key] = String(entry?.value ?? '');
      return acc;
    }, {});
  }
  if (typeof value === 'object') {
    return Object.entries(value).reduce((acc, [key, val]) => {
      const cleanKey = String(key || '').trim();
      if (!cleanKey) return acc;
      acc[cleanKey] = String(val ?? '');
      return acc;
    }, {});
  }
  return {};
};

const deriveRuntimePortsFromRestPod = (pod = {}) => {
  if (!pod || typeof pod !== 'object') return [];
  const publicIp = String(pod.publicIp || pod.ip || '').trim();
  const exposed = Array.isArray(pod.ports) ? pod.ports : [];
  const portMappings = pod.portMappings && typeof pod.portMappings === 'object' ? pod.portMappings : {};
  const typeByPrivatePort = new Map();
  exposed.forEach((spec) => {
    const parsed = parseRunpodPortSpec(spec);
    if (parsed.privatePort > 0) {
      typeByPrivatePort.set(parsed.privatePort, parsed.type || '');
    }
  });
  const entries = [];
  Object.entries(portMappings).forEach(([internal, external]) => {
    const parsed = parseRunpodPortSpec(internal);
    const privatePort = Number(parsed.privatePort || 0) || 0;
    const publicPort = Number(external || 0) || 0;
    if (!privatePort && !publicPort) return;
    entries.push(
      normalizeRunpodPort({
        ip: publicIp,
        isIpPublic: !!publicIp,
        privatePort,
        publicPort,
        type: parsed.type || typeByPrivatePort.get(privatePort) || ''
      })
    );
  });
  if (!entries.length) {
    typeByPrivatePort.forEach((type, privatePort) => {
      entries.push(
        normalizeRunpodPort({
          ip: publicIp,
          isIpPublic: !!publicIp,
          privatePort,
          publicPort: 0,
          type: type || ''
        })
      );
    });
  }
  const seen = new Set();
  return entries.filter((entry) => {
    if (!entry) return false;
    const key = `${entry.privatePort}:${entry.publicPort}:${entry.ip}:${entry.type}`;
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
};

const normalizeRunpodPod = (pod = {}) => {
  if (!pod || typeof pod !== 'object') return null;
  const id = String(pod.id || '').trim();
  if (!id) return null;
  const runtime = pod.runtime && typeof pod.runtime === 'object' ? pod.runtime : {};
  let ports = Array.isArray(runtime.ports) ? runtime.ports.map(normalizeRunpodPort).filter(Boolean) : [];
  if (!ports.length) {
    ports = deriveRuntimePortsFromRestPod(pod);
  }
  return {
    id,
    machineId: String(pod.machineId || '').trim(),
    podHostId: String(pod.podHostId || '').trim(),
    name: String(pod.name || '').trim() || id,
    desiredStatus: String(pod.desiredStatus || pod.status || '').trim(),
    createdAt: String(pod.createdAt || '').trim(),
    updatedAt: String(pod.updatedAt || '').trim(),
    lastStatusChange: String(pod.lastStatusChange || '').trim(),
    templateId: resolveRunpodTemplateId(pod),
    networkVolumeId: resolveRunpodNetworkVolumeId(pod),
    gpuTypeId: resolveRunpodGpuTypeId(pod),
    dataCenterId: resolveRunpodDataCenterId(pod),
    cloudType: String(
      pod?.cloudType ||
        pod?.cloud?.type ||
        (pod?.machine?.secureCloud === true ? 'SECURE' : pod?.machine?.secureCloud === false ? 'COMMUNITY' : '')
    ).trim().toUpperCase(),
    minRAMPerGPU: Number(pod?.minRAMPerGPU || pod?.minMemoryInGb || 0) || 0,
    minVCPUPerGPU: Number(pod?.minVCPUPerGPU || pod?.minVcpuCount || 0) || 0,
    costPerHr: Number(pod?.costPerHr || 0) || 0,
    adjustedCostPerHr: Number(pod?.adjustedCostPerHr || 0) || 0,
    imageName: String(pod.imageName || pod.image || '').trim(),
    machine: pod.machine && typeof pod.machine === 'object' ? pod.machine : {},
    runtime: {
      uptimeInSeconds: Number(runtime.uptimeInSeconds || 0) || 0,
      ports
    }
  };
};

const extractRunpodPods = (data = {}) => {
  const direct = Array.isArray(data?.myself?.pods) ? data.myself.pods : null;
  if (direct) return direct.map(normalizeRunpodPod).filter(Boolean);
  const alt = Array.isArray(data?.pods) ? data.pods : null;
  if (alt) return alt.map(normalizeRunpodPod).filter(Boolean);
  return [];
};

const runpodGraphqlRequest = async (apiKey = '', query = '', variables = {}) => {
  const key = sanitizeRunpodApiKey(apiKey);
  if (!key) throw new Error('RunPod API key is required.');
  const queryText = String(query || '').trim();
  if (!queryText) throw new Error('RunPod query is empty.');
  const body = JSON.stringify({ query: queryText, variables: variables && typeof variables === 'object' ? variables : {} });
  const attempt = async ({ useQueryParam = false } = {}) => {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 20_000);
    try {
      const url = useQueryParam ? `${RUNPOD_GRAPHQL_URL}?api_key=${encodeURIComponent(key)}` : RUNPOD_GRAPHQL_URL;
      const res = await fetch(url, {
        method: 'POST',
        headers: {
          Accept: 'application/json',
          'Content-Type': 'application/json',
          Authorization: `Bearer ${key}`,
          'Api-Key': key
        },
        body,
        signal: controller.signal
      });
      const text = await res.text();
      let payload = {};
      try {
        payload = text ? JSON.parse(text) : {};
      } catch (_err) {
        throw new Error(`RunPod returned invalid JSON (HTTP ${res.status}).`);
      }
      if (!res.ok) {
        const errMsg =
          String(payload?.errors?.[0]?.message || payload?.message || `RunPod API returned HTTP ${res.status}.`).trim() ||
          `RunPod API returned HTTP ${res.status}.`;
        const error = new Error(errMsg);
        error.statusCode = Number(res.status || 0) || 0;
        throw error;
      }
      if (Array.isArray(payload?.errors) && payload.errors.length) {
        throw new Error(String(payload.errors[0]?.message || 'RunPod GraphQL error.').trim() || 'RunPod GraphQL error.');
      }
      return payload?.data && typeof payload.data === 'object' ? payload.data : {};
    } finally {
      clearTimeout(timeout);
    }
  };
  try {
    return await attempt({ useQueryParam: false });
  } catch (err) {
    if (err?.name === 'AbortError') throw new Error('RunPod request timed out.');
    const statusCode = Number(err?.statusCode || 0) || 0;
    if (statusCode === 401 || statusCode === 403) {
      try {
        return await attempt({ useQueryParam: true });
      } catch (retryErr) {
        const masked = maskRunpodKey(key);
        const base = String(retryErr?.message || err?.message || 'RunPod authentication failed.').trim() || 'RunPod authentication failed.';
        throw new Error(`${base} (key ${masked.preview}, len ${masked.length})`);
      }
    }
    throw err;
  }
};

const runpodRestRequest = async (apiKey = '', pathName = '', { method = 'GET', body = undefined } = {}) => {
  const key = sanitizeRunpodApiKey(apiKey);
  if (!key) throw new Error('RunPod API key is required.');
  const pathText = String(pathName || '').trim();
  if (!pathText) throw new Error('RunPod REST path is empty.');
  const url = `${RUNPOD_REST_BASE_URL}${pathText.startsWith('/') ? pathText : `/${pathText}`}`;
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 20_000);
  try {
    const res = await fetch(url, {
      method: String(method || 'GET').trim().toUpperCase(),
      headers: {
        Accept: 'application/json',
        Authorization: `Bearer ${key}`,
        ...(body ? { 'Content-Type': 'application/json' } : {})
      },
      body: body ? JSON.stringify(body) : undefined,
      signal: controller.signal
    });
    const text = await res.text();
    let parsed = {};
    try {
      parsed = text ? JSON.parse(text) : {};
    } catch (_err) {
      throw new Error(`RunPod REST returned invalid JSON (HTTP ${res.status}).`);
    }
    if (!res.ok) {
      const msg =
        String(parsed?.message || parsed?.error || parsed?.errors?.[0]?.message || `RunPod REST returned HTTP ${res.status}.`).trim() ||
        `RunPod REST returned HTTP ${res.status}.`;
      throw new Error(msg);
    }
    return parsed;
  } catch (err) {
    if (err?.name === 'AbortError') throw new Error('RunPod REST request timed out.');
    throw err;
  } finally {
    clearTimeout(timeout);
  }
};

const RUNPOD_LIST_PODS_QUERY = `
query ContentStudioPods {
  myself {
    pods {
      id
      name
      desiredStatus
      createdAt
      updatedAt
      lastStatusChange
      templateId
      networkVolumeId
      gpuTypeId
      dataCenterId
      imageName
      runtime {
        uptimeInSeconds
        ports {
          ip
          isIpPublic
          privatePort
          publicPort
          type
        }
      }
      machine {
        gpuDisplayName
        podHostId
      }
    }
  }
}
`;

const RUNPOD_LIST_PODS_QUERY_FALLBACK = `
query ContentStudioPodsFallback {
  myself {
    pods {
      id
      name
      desiredStatus
      createdAt
      updatedAt
      lastStatusChange
      templateId
      networkVolumeId
      gpuTypeId
      dataCenterId
    }
  }
}
`;

const RUNPOD_ACCOUNT_QUERY = `
query ContentStudioRunpodAccount {
  myself {
    id
    clientBalance
  }
}
`;

const RUNPOD_GET_POD_QUERY = `
query ContentStudioPodById($podId: String!) {
  pod(input: { podId: $podId }) {
    id
    name
    desiredStatus
    createdAt
    updatedAt
    lastStatusChange
    templateId
    networkVolumeId
    gpuTypeId
    dataCenterId
    imageName
    runtime {
      uptimeInSeconds
      ports {
        ip
        isIpPublic
        privatePort
        publicPort
        type
      }
    }
    machine {
      gpuDisplayName
      podHostId
    }
  }
}
`;

const RUNPOD_LIST_GPU_TYPES_QUERY = `
query ContentStudioGpuTypes($dataCenterId: String) {
  gpuTypes {
    id
    displayName
    memoryInGb
    secureCloud
    communityCloud
    secureLowestPrice: lowestPrice(input: { gpuCount: 1, secureCloud: true }) {
      stockStatus
      uninterruptablePrice
      availableGpuCounts
    }
    communityLowestPrice: lowestPrice(input: { gpuCount: 1, secureCloud: false }) {
      stockStatus
      uninterruptablePrice
      availableGpuCounts
    }
    anyLowestPrice: lowestPrice(input: { gpuCount: 1 }) {
      stockStatus
      uninterruptablePrice
      availableGpuCounts
    }
    scopedLowestPrice: lowestPrice(input: { gpuCount: 1, dataCenterId: $dataCenterId }) {
      stockStatus
      uninterruptablePrice
      availableGpuCounts
    }
    secureScopedLowestPrice: lowestPrice(input: { gpuCount: 1, dataCenterId: $dataCenterId, secureCloud: true }) {
      stockStatus
      uninterruptablePrice
      availableGpuCounts
    }
    communityScopedLowestPrice: lowestPrice(input: { gpuCount: 1, dataCenterId: $dataCenterId, secureCloud: false }) {
      stockStatus
      uninterruptablePrice
      availableGpuCounts
    }
  }
}
`;

const RUNPOD_CREATE_POD_MUTATION = `
mutation ContentStudioCreatePod($input: PodFindAndDeployOnDemandInput!) {
  podFindAndDeployOnDemand(input: $input) {
    id
    name
    desiredStatus
    imageName
    runtime {
      uptimeInSeconds
      ports {
        ip
        isIpPublic
        privatePort
        publicPort
        type
      }
    }
    machine {
      gpuDisplayName
      podHostId
    }
  }
}
`;

const RUNPOD_START_POD_MUTATION = `
mutation ContentStudioStartPod($podId: String!, $gpuCount: Int) {
  podResume(input: { podId: $podId, gpuCount: $gpuCount }) {
    id
    name
    desiredStatus
    imageName
    runtime {
      uptimeInSeconds
      ports {
        ip
        isIpPublic
        privatePort
        publicPort
        type
      }
    }
    machine {
      gpuDisplayName
      podHostId
    }
  }
}
`;

const RUNPOD_STOP_POD_MUTATION = `
mutation ContentStudioStopPod($podId: String!) {
  podStop(input: { podId: $podId }) {
    id
    name
    desiredStatus
    imageName
    runtime {
      uptimeInSeconds
      ports {
        ip
        isIpPublic
        privatePort
        publicPort
        type
      }
    }
    machine {
      gpuDisplayName
      podHostId
    }
  }
}
`;

const RUNPOD_MIGRATE_POD_MUTATION = `
mutation ContentStudioMigratePod($input: MigratePodInput!) {
  migratePod(input: $input) {
    id
    sourcePodId
    targetPodId
    migrationType
    sourceMount
    status
    createdAt
    updatedAt
  }
}
`;

const RUNPOD_POD_MIGRATION_STATUS_QUERY = `
query ContentStudioPodMigrationStatus($migrationId: String!) {
  podMigrationById(migrationId: $migrationId) {
    id
    status
    progress
    message
    migrationType
    sourcePodId
    targetPodId
    sourceMachineId
    targetMachineId
    sourceMount
    createdAt
    updatedAt
  }
}
`;

const RUNPOD_UNLOCK_POD_MUTATION = `
mutation ContentStudioPodUnlock($input: PodLockInput!) {
  podUnlock(input: $input) {
    id
    locked
  }
}
`;

const expandHomePath = (value = '') => {
  const raw = String(value || '').trim();
  if (!raw) return '';
  if (raw === '~') return os.homedir();
  if (raw.startsWith('~/') || raw.startsWith('~\\')) {
    return path.join(os.homedir(), raw.slice(2));
  }
  return raw;
};

const quoteShellArg = (value = '') => `'${String(value || '').replace(/'/g, `'\\''`)}'`;
const sanitizeSshOutput = (value = '', maxLen = 900) => {
  const text = String(value || '');
  if (!text) return '';
  const cleaned = text
    .split(/\r?\n/)
    .map((line) => String(line || '').trim())
    .filter((line) => line && !/^Warning:\s+Permanently added\b/i.test(line))
    .join(' | ');
  if (!cleaned) return '';
  if (cleaned.length <= maxLen) return cleaned;
  return `${cleaned.slice(0, Math.max(120, maxLen - 3))}...`;
};

const buildSshFailureMessage = ({ code = null, stdout = '', stderr = '', fallback = 'SSH command failed.' } = {}) => {
  const cleanStderr = sanitizeSshOutput(stderr);
  const cleanStdout = sanitizeSshOutput(stdout);
  const codePart = Number.isFinite(Number(code)) ? `SSH exited with ${Number(code)}.` : 'SSH command failed.';
  const detailParts = [];
  if (cleanStderr) detailParts.push(`stderr: ${cleanStderr}`);
  if (cleanStdout) detailParts.push(`stdout: ${cleanStdout}`);
  if (!detailParts.length) return String(fallback || codePart).trim() || codePart;
  return `${codePart} ${detailParts.join(' ')}`.trim();
};

const RUNPOD_COMFY_CONNECT_ABORTED = '__RUNPOD_COMFY_CONNECT_ABORTED__';

const assertRunpodComfyConnectNotAborted = () => {
  if (runpodComfyConnectAbortRequested) throw new Error(RUNPOD_COMFY_CONNECT_ABORTED);
};

const isRunpodComfyConnectAbortedError = (message = '') => String(message || '').includes(RUNPOD_COMFY_CONNECT_ABORTED);

const isSshEndpointNotReadyError = (message = '') =>
  /connection refused|operation timed out|timed out|connection reset|no route to host|network is unreachable|connection closed/i.test(
    String(message || '')
  );

const COMFY_CHECK_IDS = ['pod_state', 'ssh_endpoint', 'ssh_auth', 'workspace_paths', 'runtime_diagnostics', 'launch_handoff'];

const createDefaultComfyChecks = () => ({
  pod_state: { status: 'idle', message: '' },
  ssh_endpoint: { status: 'idle', message: '' },
  ssh_auth: { status: 'idle', message: '' },
  workspace_paths: { status: 'idle', message: '' },
  runtime_diagnostics: { status: 'idle', message: '' },
  launch_handoff: { status: 'idle', message: '' }
});

const normalizeComfyChecks = (value = null) => {
  const raw = value && typeof value === 'object' ? value : {};
  const base = createDefaultComfyChecks();
  COMFY_CHECK_IDS.forEach((id) => {
    const entry = raw[id] && typeof raw[id] === 'object' ? raw[id] : {};
    base[id] = {
      status: String(entry?.status || 'idle').trim() || 'idle',
      message: String(entry?.message || '').trim()
    };
  });
  return base;
};

const normalizeComfySshAuth = (value = null) => {
  const raw = value && typeof value === 'object' ? value : {};
  const status = String(raw?.status || 'unknown').trim().toLowerCase();
  return {
    status: ['passed', 'failed', 'unknown'].includes(status) ? status : 'unknown',
    message: String(raw?.message || '').trim(),
    keyPath: String(raw?.keyPath || '').trim(),
    mode: String(raw?.mode || '').trim(),
    checkedAt: Number(raw?.checkedAt || 0) || 0
  };
};

const withComfyCheck = (checks = null, stepId = '', status = 'idle', message = '') => {
  const id = String(stepId || '').trim();
  const next = normalizeComfyChecks(checks);
  if (!COMFY_CHECK_IDS.includes(id)) return next;
  next[id] = {
    status: String(status || 'idle').trim() || 'idle',
    message: String(message || '').trim()
  };
  return next;
};

const loadRunpodComfyState = () => {
  try {
    if (!fs.existsSync(RUNPOD_COMFY_STATE_FILE)) {
      return {
        podId: '',
        proxyUrl: '',
        templateId: '',
        networkVolumeId: '',
        gpuTypeId: '',
        dataCenterId: '',
        podStatus: 'idle',
        statusDetail: '',
        lastError: '',
        lastStartedTime: 0,
        migrationReport: null,
        remoteTerminalIo: [],
        safeModeRequired: false,
        lastLaunchMode: '',
        sshAuth: normalizeComfySshAuth(),
        comfyChecks: createDefaultComfyChecks()
      };
    }
    const raw = fs.readFileSync(RUNPOD_COMFY_STATE_FILE, 'utf8');
    const parsed = JSON.parse(raw);
    return {
      podId: String(parsed?.podId || '').trim(),
      proxyUrl: String(parsed?.proxyUrl || '').trim(),
      templateId: String(parsed?.templateId || '').trim(),
      networkVolumeId: String(parsed?.networkVolumeId || '').trim(),
      gpuTypeId: String(parsed?.gpuTypeId || '').trim(),
      dataCenterId: String(parsed?.dataCenterId || '').trim(),
      podStatus: String(parsed?.podStatus || 'idle').trim() || 'idle',
      statusDetail: String(parsed?.statusDetail || '').trim(),
      lastError: String(parsed?.lastError || '').trim(),
      lastStartedTime: Number(parsed?.lastStartedTime || 0) || 0,
      migrationReport: parsed?.migrationReport && typeof parsed.migrationReport === 'object' ? parsed.migrationReport : null,
      remoteTerminalIo: Array.isArray(parsed?.remoteTerminalIo) ? parsed.remoteTerminalIo.filter((entry) => entry && typeof entry === 'object').slice(-80) : [],
      safeModeRequired: !!parsed?.safeModeRequired,
      lastLaunchMode: String(parsed?.lastLaunchMode || '').trim(),
      sshAuth: normalizeComfySshAuth(parsed?.sshAuth),
      comfyChecks: normalizeComfyChecks(parsed?.comfyChecks)
    };
  } catch (_err) {
    return {
      podId: '',
      proxyUrl: '',
      templateId: '',
      networkVolumeId: '',
      gpuTypeId: '',
      dataCenterId: '',
      podStatus: 'idle',
      statusDetail: '',
      lastError: '',
      lastStartedTime: 0,
      migrationReport: null,
      remoteTerminalIo: [],
      safeModeRequired: false,
      lastLaunchMode: '',
      sshAuth: normalizeComfySshAuth(),
      comfyChecks: createDefaultComfyChecks()
    };
  }
};

const saveRunpodComfyState = (patch = {}) => {
  const prev = loadRunpodComfyState();
  const next = {
    podId: String(patch?.podId ?? (prev.podId || '')).trim(),
    proxyUrl: String(patch?.proxyUrl ?? (prev.proxyUrl || '')).trim(),
    templateId: String(patch?.templateId ?? (prev.templateId || '')).trim(),
    networkVolumeId: String(patch?.networkVolumeId ?? (prev.networkVolumeId || '')).trim(),
    gpuTypeId: String(patch?.gpuTypeId ?? (prev.gpuTypeId || '')).trim(),
    dataCenterId: String(patch?.dataCenterId ?? (prev.dataCenterId || '')).trim(),
    podStatus: String(patch?.podStatus ?? (prev.podStatus || 'idle')).trim() || 'idle',
    statusDetail: String(patch?.statusDetail ?? (prev.statusDetail || '')).trim(),
    lastError: String(patch?.lastError ?? (prev.lastError || '')).trim(),
    lastStartedTime: Number(patch?.lastStartedTime ?? (prev.lastStartedTime || 0)) || 0,
    migrationReport:
      patch && Object.prototype.hasOwnProperty.call(patch, 'migrationReport')
        ? patch?.migrationReport && typeof patch.migrationReport === 'object'
          ? patch.migrationReport
          : null
        : prev.migrationReport && typeof prev.migrationReport === 'object'
        ? prev.migrationReport
        : null,
    remoteTerminalIo:
      patch && Object.prototype.hasOwnProperty.call(patch, 'remoteTerminalIo')
        ? Array.isArray(patch?.remoteTerminalIo)
          ? patch.remoteTerminalIo
              .map((entry) => (entry && typeof entry === 'object' ? entry : null))
              .filter(Boolean)
              .slice(-80)
          : []
        : Array.isArray(prev.remoteTerminalIo)
        ? prev.remoteTerminalIo.slice(-80)
        : [],
    safeModeRequired: Object.prototype.hasOwnProperty.call(patch || {}, 'safeModeRequired') ? !!patch?.safeModeRequired : !!prev.safeModeRequired,
    lastLaunchMode: String(patch?.lastLaunchMode ?? (prev.lastLaunchMode || '')).trim(),
    sshAuth: normalizeComfySshAuth(patch?.sshAuth ?? prev.sshAuth),
    comfyChecks: normalizeComfyChecks(patch?.comfyChecks ?? prev.comfyChecks),
    updatedAt: Date.now()
  };
  try {
    fs.writeFileSync(RUNPOD_COMFY_STATE_FILE, JSON.stringify(next, null, 2), 'utf8');
  } catch (_err) {}
  return next;
};

const pushRunpodTerminalIo = (entry = {}) => {
  const prev = loadRunpodComfyState();
  const list = Array.isArray(prev.remoteTerminalIo) ? prev.remoteTerminalIo.slice(-79) : [];
  const nextEntry = {
    at: Date.now(),
    type: String(entry?.type || 'info').trim() || 'info',
    mode: String(entry?.mode || '').trim(),
    endpoint: String(entry?.endpoint || '').trim(),
    command: String(entry?.command || '').trim(),
    result: String(entry?.result || '').trim(),
    code: Number(entry?.code || 0) || 0,
    stdout: sanitizeSshOutput(String(entry?.stdout || ''), 800),
    stderr: sanitizeSshOutput(String(entry?.stderr || ''), 800)
  };
  list.push(nextEntry);
  saveRunpodComfyState({ remoteTerminalIo: list });
  return list;
};

const isRunpodPodRunning = (pod = null) => {
  const status = String(pod?.desiredStatus || pod?.status || '').trim().toLowerCase();
  if (!status) return false;
  if (/(install|initializ|start|queue|provision|create|stop|exit|terminat|suspend|offline|idle|fail|error)/i.test(status)) return false;
  return /^(running|active|ready)$/i.test(status) || /\brunning\b/i.test(status);
};
const buildComfyProxyUrl = (podId = '', port = 8188) => {
  const cleanId = String(podId || '').trim();
  const cleanPort = Math.max(1, Number(port || 8188) || 8188);
  if (!cleanId) return '';
  return `https://${cleanId}-${cleanPort}.proxy.runpod.net`;
};

const isLocalPortAvailable = async (port = 8188, host = '127.0.0.1') =>
  await new Promise((resolve) => {
    const server = net.createServer();
    const done = (ok) => {
      try {
        server.close();
      } catch (_err) {}
      resolve(!!ok);
    };
    server.once('error', () => done(false));
    server.listen(Number(port || 0), host, () => done(true));
  });

const stopComfyTunnel = async () => {
  if (!activeComfyTunnel?.child) {
    activeComfyTunnel = null;
    return;
  }
  const child = activeComfyTunnel.child;
  await new Promise((resolve) => {
    let settled = false;
    const finish = () => {
      if (settled) return;
      settled = true;
      resolve();
    };
    child.once('close', finish);
    try {
      child.kill('SIGTERM');
    } catch (_err) {
      finish();
      return;
    }
    setTimeout(() => {
      try {
        if (!child.killed) child.kill('SIGKILL');
      } catch (_err) {}
      finish();
    }, 2500);
  });
  activeComfyTunnel = null;
};

const ensureComfyTunnel = async ({ pod = null, sshKeyPath = '', comfyPort = 8188 } = {}) => {
  const keyPath = path.resolve(expandHomePath(String(sshKeyPath || '').trim() || '~/.ssh/id_ed25519'));
  if (!fs.existsSync(keyPath)) throw new Error(`SSH key not found: ${keyPath}`);
  const podId = String(pod?.id || '').trim();
  if (!podId) throw new Error('Pod ID is required to open ComfyUI tunnel.');
  const users = getRunpodProxySshUsers(pod);
  if (!users.length) throw new Error('Pod proxy SSH user is unavailable.');
  const proxyUser = String(users[0] || '').trim();
  if (!proxyUser) throw new Error('Pod proxy SSH user is unavailable.');
  const localPortCandidates = [Number(comfyPort || 8188) || 8188, 18188, 28188].filter((p, i, arr) => p > 0 && arr.indexOf(p) === i);

  if (
    activeComfyTunnel &&
    activeComfyTunnel.podId === podId &&
    activeComfyTunnel.proxyUser === proxyUser &&
    activeComfyTunnel.comfyPort === Number(comfyPort || 8188) &&
    activeComfyTunnel.child &&
    !activeComfyTunnel.child.killed
  ) {
    const isOpen = await runpodProbeUrl(`http://127.0.0.1:${activeComfyTunnel.localPort}`, { timeoutMs: 3000 });
    if (isOpen.success || Number(isOpen.status || 0) > 0) {
      return { localUrl: `http://127.0.0.1:${activeComfyTunnel.localPort}`, localPort: activeComfyTunnel.localPort, proxyUser };
    }
  }

  await stopComfyTunnel();
  let lastError = '';
  for (const localPort of localPortCandidates) {
    const available = await isLocalPortAvailable(localPort);
    if (!available) continue;
    const args = [
      '-N',
      '-o',
      'BatchMode=yes',
      '-o',
      'ExitOnForwardFailure=yes',
      '-o',
      'StrictHostKeyChecking=no',
      '-o',
      'UserKnownHostsFile=/dev/null',
      '-o',
      'ServerAliveInterval=30',
      '-i',
      keyPath,
      '-L',
      `${localPort}:127.0.0.1:${Number(comfyPort || 8188) || 8188}`,
      `${proxyUser}@ssh.runpod.io`
    ];
    const child = spawn('ssh', args, { stdio: ['ignore', 'pipe', 'pipe'] });
    let stderr = '';
    child.stderr.on('data', (chunk) => {
      stderr += chunk.toString();
    });
    child.stdout.on('data', () => {});
    const ready = await new Promise((resolve) => {
      let settled = false;
      const finish = (ok) => {
        if (settled) return;
        settled = true;
        resolve(!!ok);
      };
      child.once('error', () => finish(false));
      child.once('close', () => finish(false));
      setTimeout(async () => {
        const probe = await runpodProbeUrl(`http://127.0.0.1:${localPort}`, { timeoutMs: 3000 });
        finish(probe.success || Number(probe.status || 0) > 0);
      }, 1200);
    });
    if (ready) {
      activeComfyTunnel = {
        child,
        podId,
        proxyUser,
        localPort,
        comfyPort: Number(comfyPort || 8188) || 8188,
        startedAt: Date.now()
      };
      child.on('close', () => {
        if (activeComfyTunnel?.child === child) activeComfyTunnel = null;
      });
      return { localUrl: `http://127.0.0.1:${localPort}`, localPort, proxyUser };
    }
    try {
      child.kill('SIGTERM');
    } catch (_err) {}
    lastError = String(stderr || `Failed to bind local tunnel port ${localPort}.`).trim() || `Failed to bind local tunnel port ${localPort}.`;
  }
  throw new Error(`Could not establish local ComfyUI tunnel. ${lastError}`.trim());
};
const isRunpodCapacityError = (err = '') =>
  /(gpu|capacity|available|no longer available|insufficient|zero gpu|migration|required|out of stock)/i.test(String(err || '').trim());

const shouldUseRestFallbackMigration = () => String(process.env.RUNPOD_COMFY_ALLOW_RECREATE_MIGRATION || '').trim() === '1';

const buildRunpodNativeMigrationMessage = (message = '') => {
  const base = String(message || 'The selected pod cannot start because its GPU is unavailable.').trim();
  return `${base} RunPod native pod migration could not complete automatically. Use RunPod's built-in pod migration from the dashboard, then run the migrated pod and click Auto Connect ComfyUI again.`;
};

const normalizeRunpodMigration = (migration = {}) => {
  if (!migration || typeof migration !== 'object') return null;
  const id = String(migration.id || '').trim();
  if (!id) return null;
  return {
    id,
    sourcePodId: String(migration.sourcePodId || '').trim(),
    targetPodId: String(migration.targetPodId || '').trim(),
    migrationType: String(migration.migrationType || '').trim(),
    sourceMount: String(migration.sourceMount || '').trim(),
    status: String(migration.status || '').trim().toUpperCase(),
    progress: Number(migration.progress || 0) || 0,
    message: String(migration.message || '').trim(),
    sourceMachineId: String(migration.sourceMachineId || '').trim(),
    targetMachineId: String(migration.targetMachineId || '').trim(),
    createdAt: String(migration.createdAt || '').trim(),
    updatedAt: String(migration.updatedAt || '').trim()
  };
};

const isRunpodMigrationTerminalStatus = (status = '') => /^(COMPLETED|FAILED|CANCELLED|CANCELED)$/i.test(String(status || '').trim());

const getRunpodMigrationStatus = async (apiKey = '', migrationId = '') => {
  const id = String(migrationId || '').trim();
  if (!id) throw new Error('RunPod migration ID is required.');
  const data = await runpodGraphqlRequest(apiKey, RUNPOD_POD_MIGRATION_STATUS_QUERY, { migrationId: id });
  const migration = normalizeRunpodMigration(data?.podMigrationById || null);
  if (!migration) throw new Error(`RunPod did not return migration status for ${id}.`);
  return migration;
};

const startRunpodNativePodMigration = async (apiKey = '', podId = '') => {
  const sourcePodId = String(podId || '').trim();
  if (!sourcePodId) throw new Error('Source pod ID is required for RunPod migration.');
  const data = await runpodGraphqlRequest(apiKey, RUNPOD_MIGRATE_POD_MUTATION, { input: { podId: sourcePodId } });
  const migration = normalizeRunpodMigration(data?.migratePod || null);
  if (!migration) throw new Error('RunPod did not return a pod migration.');
  return migration;
};

const waitForRunpodNativePodMigration = async ({
  apiKey = '',
  sourcePodId = '',
  migration = null,
  timeoutMs = 10 * 60_000,
  onProgress = null
} = {}) => {
  let current = normalizeRunpodMigration(migration);
  if (!current) current = await startRunpodNativePodMigration(apiKey, sourcePodId);
  const startedAt = Date.now();
  let lastStatusLine = '';
  let lastHeartbeatAt = 0;
  while (Date.now() - startedAt < Math.max(30_000, Number(timeoutMs || 10 * 60_000))) {
    const status = String(current.status || '').trim().toUpperCase();
    const progress = Number(current.progress || 0) || 0;
    const targetPodId = String(current.targetPodId || '').trim();
    const elapsedSec = Math.max(0, Math.round((Date.now() - startedAt) / 1000));
    const detailParts = [
      `RunPod native migration ${current.id}`,
      status ? `status ${status}` : '',
      progress ? `${Math.round(progress)}%` : '',
      targetPodId ? `target ${targetPodId}` : '',
      current.message ? current.message : ''
    ].filter(Boolean);
    const statusLine = detailParts.join(' • ');
    if (statusLine && (statusLine !== lastStatusLine || Date.now() - lastHeartbeatAt >= 15_000)) {
      if (typeof onProgress === 'function') onProgress({ ...current, statusLine });
      lastStatusLine = statusLine;
      lastHeartbeatAt = Date.now();
    }

    // RunPod migration can stay IN_PROGRESS while target pod is already usable.
    // If the target pod is running, proceed to startup checks immediately.
    if (targetPodId) {
      const targetPod = await findPodSnapshotById(apiKey, targetPodId);
      if (targetPod && isRunpodPodRunning(targetPod)) {
        const probe8188 = await runpodProbeUrl(buildComfyProxyUrl(targetPodId, 8188), { timeoutMs: 3500 });
        const probe8888 = await runpodProbeUrl(buildComfyProxyUrl(targetPodId, 8888), { timeoutMs: 3500 });
        const earlyLine =
          `RunPod target pod ${targetPodId} is RUNNING (${elapsedSec}s); proceeding before terminal migration status.` +
          ` 8188=${Number(probe8188?.status || 0) || 'n/a'}, 8888=${Number(probe8888?.status || 0) || 'n/a'}.`;
        if (typeof onProgress === 'function') {
          onProgress({
            ...current,
            statusLine: earlyLine,
            earlyReady: true,
            probe8188: Number(probe8188?.status || 0) || 0,
            probe8888: Number(probe8888?.status || 0) || 0
          });
        }
        return { migration: current, pod: targetPod, earlyReady: true };
      }
    }
    if (isRunpodMigrationTerminalStatus(status)) {
      if (status !== 'COMPLETED') {
        throw new Error(current.message || `RunPod migration ${current.id} ended with status ${status}.`);
      }
      let pod = null;
      const podLookupStartedAt = Date.now();
      while (!pod && Date.now() - podLookupStartedAt < 60_000) {
        if (!targetPodId) break;
        pod = await findPodSnapshotById(apiKey, targetPodId);
        if (!pod) await new Promise((resolve) => setTimeout(resolve, 2500));
      }
      if (!pod) {
        throw new Error(
          targetPodId
            ? `RunPod migration ${current.id} completed but target pod ${targetPodId} was not found yet.`
            : `RunPod migration ${current.id} completed without a target pod ID.`
        );
      }
      return { migration: current, pod };
    }
    await new Promise((resolve) => setTimeout(resolve, 5000));
    current = await getRunpodMigrationStatus(apiKey, current.id);
  }
  throw new Error(`RunPod migration did not complete within ${Math.round(Math.max(30_000, Number(timeoutMs || 10 * 60_000)) / 1000)} seconds.`);
};

const migrateRunpodPodNatively = async ({ apiKey = '', sourcePodId = '', timeoutMs = 10 * 60_000, onProgress = null } = {}) => {
  const cleanSourcePodId = String(sourcePodId || '').trim();
  const migration = await startRunpodNativePodMigration(apiKey, cleanSourcePodId);
  if (typeof onProgress === 'function') {
    onProgress({ ...migration, statusLine: `RunPod native migration ${migration.id} started for ${cleanSourcePodId}.` });
  }
  try {
    return await waitForRunpodNativePodMigration({
      apiKey,
      sourcePodId: cleanSourcePodId,
      migration,
      timeoutMs,
      onProgress
    });
  } finally {
    try {
      await runpodGraphqlRequest(apiKey, RUNPOD_UNLOCK_POD_MUTATION, { input: { podId: cleanSourcePodId } });
    } catch (_err) {}
  }
};

const runpodProbeUrl = async (targetUrl = '', { timeoutMs = 12000 } = {}) => {
  const url = sanitizeHttpUrl(targetUrl);
  if (!url) return { success: false, ok: false, status: 0, error: 'Invalid URL.' };
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), Math.max(1000, Number(timeoutMs || 12000)));
  try {
    const res = await fetch(url, {
      method: 'GET',
      redirect: 'follow',
      signal: controller.signal,
      headers: { 'User-Agent': 'Content-Studio/1.0' }
    });
    try {
      await res.body?.cancel();
    } catch (_err) {}
    return { success: true, ok: res.ok, status: Number(res.status || 0), finalUrl: String(res.url || url) };
  } catch (err) {
    return { success: false, ok: false, status: 0, error: String(err?.message || 'Probe failed.').trim() || 'Probe failed.' };
  } finally {
    clearTimeout(timeout);
  }
};

const runAvatarForegroundExtraction = async ({
  inputPath = '',
  outputPath = '',
  maskOutputPath = '',
  startSec = 0,
  endSec = 0,
  maxFrames = 0,
  fastMode = false,
  onProgress = null
} = {}) => {
  const inPath = String(inputPath || '').trim();
  const outPath = String(outputPath || '').trim();
  if (!inPath) throw new Error('Foreground extraction input path is empty.');
  if (!outPath) throw new Error('Foreground extraction output path is empty.');
  const maskPath = String(maskOutputPath || '').trim();
  const scriptPath = path.join(__dirname, 'scripts', 'extract_avatar_foreground.py');
  if (!fs.existsSync(scriptPath)) {
    throw new Error(`Foreground extractor script not found: ${scriptPath}`);
  }
  const start = Math.max(0, Number(startSec || 0));
  const end = Math.max(start + 0.08, Number(endSec || start + 1));
  const pyArgs = [
    scriptPath,
    '--input',
    inPath,
    '--output',
    outPath,
    '--start',
    String(start),
    '--end',
    String(end),
    '--bg-color',
    '0,0,0'
  ];
  if (maskPath) {
    pyArgs.push('--mask-output', maskPath);
  }
  if (Number(maxFrames) > 0) {
    pyArgs.push('--max-frames', String(Math.max(1, Math.round(Number(maxFrames)))));
  }
  if (fastMode) {
    pyArgs.push('--fast-mode');
  }
  const reportProgress = (percent, message = '') => {
    if (typeof onProgress !== 'function') return;
    const pct = Number(percent);
    if (!Number.isFinite(pct) && !String(message || '').trim()) return;
    onProgress(Number.isFinite(pct) ? pct : NaN, String(message || '').trim());
  };
  const runPythonCommand = (pythonBin, args = []) =>
    new Promise((resolve, reject) => {
      const proc = spawn(pythonBin, args, { stdio: ['ignore', 'pipe', 'pipe'] });
      let out = '';
      let err = '';
      proc.stdout.on('data', (d) => {
        out += d.toString();
      });
      proc.stderr.on('data', (d) => {
        err += d.toString();
      });
      proc.on('error', (spawnErr) => reject(spawnErr));
      proc.on('close', (code) => {
        if (code !== 0) {
          reject(new Error(String(err || out || `python exited with ${code}`).trim()));
          return;
        }
        resolve({ out, err });
      });
    });
  const ensureModuleAvailable = async (pythonBin, moduleNameRaw = '') => {
    const moduleName = String(moduleNameRaw || '').trim();
    if (!moduleName) return false;
    const installPlanByModule = {
      cv2: ['opencv-python-headless'],
      rembg: ['rembg', 'onnxruntime', 'pillow'],
      PIL: ['pillow'],
      onnxruntime: ['onnxruntime']
    };
    const packages = installPlanByModule[moduleName] || [moduleName];
    try {
      reportProgress(5, `Checking Python module: ${moduleName}`);
      await runPythonCommand(pythonBin, ['-c', `import ${moduleName}`]);
      reportProgress(8, `Module ready: ${moduleName}`);
      return true;
    } catch (_importErr) {
      reportProgress(10, `Installing missing module: ${moduleName}`);
      const installAttempts = [
        ['-m', 'pip', 'install', '--user', '--disable-pip-version-check', ...packages],
        ['-m', 'pip', 'install', '--disable-pip-version-check', ...packages]
      ];
      for (const installArgs of installAttempts) {
        try {
          await runPythonCommand(pythonBin, installArgs);
          await runPythonCommand(pythonBin, ['-c', `import ${moduleName}`]);
          reportProgress(14, `Installed module: ${moduleName}`);
          return true;
        } catch (_installErr) {}
      }
      return false;
    }
  };
  const tryRun = (pythonBin) =>
    new Promise((resolve, reject) => {
      const proc = spawn(pythonBin, pyArgs, { stdio: ['ignore', 'pipe', 'pipe'] });
      let out = '';
      let err = '';
      let stdoutBuffer = '';
      proc.stdout.on('data', (d) => {
        const text = d.toString();
        out += text;
        stdoutBuffer += text;
        const lines = stdoutBuffer.split(/\r?\n/);
        stdoutBuffer = lines.pop() || '';
        lines.forEach((lineRaw) => {
          const line = String(lineRaw || '').trim();
          if (!line) return;
          try {
            const parsed = JSON.parse(line);
            const msg = String(parsed?.message || '').trim();
            const pctRaw = Number(parsed?.progress);
            if (typeof onProgress === 'function' && (Number.isFinite(pctRaw) || msg)) {
              onProgress(Number.isFinite(pctRaw) ? Math.max(0, Math.min(100, pctRaw)) : NaN, msg);
            }
          } catch (_err) {}
        });
      });
      proc.stderr.on('data', (d) => {
        err += d.toString();
      });
      proc.on('error', (spawnErr) => reject(spawnErr));
      proc.on('close', (code) => {
        if (code !== 0) {
          const msg = String(err || out || `extractor exited with ${code}`).trim();
          const e = new Error(msg);
          const moduleMatch = msg.match(/No module named ['"]?([A-Za-z0-9_.-]+)['"]?/i);
          if (moduleMatch) {
            e.code = 'MISSING_PY_MODULE';
            e.moduleName = String(moduleMatch[1] || '').trim();
          }
          reject(e);
          return;
        }
        const lines = String(out || '')
          .split(/\r?\n/)
          .map((v) => v.trim())
          .filter(Boolean);
        let parsed = null;
        for (let i = lines.length - 1; i >= 0; i -= 1) {
          try {
            parsed = JSON.parse(lines[i]);
            break;
          } catch (_err) {}
        }
        if (parsed?.success === false) {
          reject(new Error(String(parsed.error || 'Foreground extraction failed.')));
          return;
        }
        resolve(parsed || {});
      });
    });
  let firstErr = null;
  let parsedResult = {};
  const pythonBins = ['python3', 'python'];
  const requiredModelModules = ['cv2', 'rembg', 'PIL'];
  reportProgress(2, 'Starting Python foreground extraction');
  for (const bin of pythonBins) {
    reportProgress(3, `Checking Python runtime: ${bin}`);
    let modulesReady = true;
    for (let modIdx = 0; modIdx < requiredModelModules.length; modIdx += 1) {
      const mod = requiredModelModules[modIdx];
      const checkPct = 4 + Math.round((modIdx / Math.max(1, requiredModelModules.length)) * 18);
      reportProgress(checkPct, `Verifying dependency: ${mod}`);
      // Enforce model-based pipeline dependencies before running extraction.
      // If install fails for this interpreter, we try the next python binary.
      // This guarantees option-1 behavior instead of silent heuristic fallback.
      // eslint-disable-next-line no-await-in-loop
      const ready = await ensureModuleAvailable(bin, mod);
      if (!ready) {
        modulesReady = false;
        if (!firstErr) firstErr = new Error(`Missing dependency '${mod}' for avatar matting model.`);
        break;
      }
    }
    if (!modulesReady) continue;
    reportProgress(24, 'Launching matting model');
    try {
      parsedResult = await tryRun(bin);
      reportProgress(100, 'Foreground extraction complete');
      firstErr = null;
      break;
    } catch (err) {
      if (!firstErr) firstErr = err;
      if (err?.code === 'MISSING_PY_MODULE' && err?.moduleName) {
        const ready = await ensureModuleAvailable(bin, err.moduleName);
        if (ready) {
          parsedResult = await tryRun(bin);
          firstErr = null;
          break;
        }
      }
    }
  }
  if (firstErr) {
    const missing = String(firstErr?.message || '').match(/No module named ['"]?([A-Za-z0-9_.-]+)['"]?/i);
    if (missing) {
      const moduleName = String(missing[1] || '').trim();
      const installHint =
        moduleName === 'cv2'
          ? 'opencv-python-headless'
          : moduleName === 'rembg'
          ? 'rembg onnxruntime pillow'
          : moduleName === 'PIL'
          ? 'pillow'
          : moduleName || 'required-package';
      throw new Error(
        `${firstErr.message} (auto-install failed). Install with: python3 -m pip install ${installHint}`
      );
    }
    throw firstErr;
  }
  if (!fs.existsSync(outPath)) {
    throw new Error('Foreground extraction did not produce output video.');
  }
  const outMask = String(parsedResult?.maskOutput || maskPath || '').trim();
  return {
    colorPath: outPath,
    maskPath: outMask && fs.existsSync(outMask) ? outMask : ''
  };
};

const downloadRemoteMediaToFile = async (url = '', outputPath = '') => {
  const rawUrl = String(url || '').trim();
  const outPath = String(outputPath || '').trim();
  if (!rawUrl) throw new Error('Remote media URL is empty.');
  if (!outPath) throw new Error('Remote media output path is empty.');
  const res = await fetch(rawUrl, { redirect: 'follow' });
  if (!res.ok) {
    throw new Error(`Failed to download remote media (${res.status})`);
  }
  const arrayBuffer = await res.arrayBuffer();
  const buf = Buffer.from(arrayBuffer);
  fs.writeFileSync(outPath, buf);
  if (!fs.existsSync(outPath) || fs.statSync(outPath).size <= 0) {
    throw new Error('Remote media download produced an empty file.');
  }
  return outPath;
};

const hasLevelDbData = (dirPath) => {
  const levelDbDir = path.join(dirPath, 'Local Storage', 'leveldb');
  if (!fs.existsSync(levelDbDir)) return false;
  try {
    const entries = fs.readdirSync(levelDbDir);
    return entries.some((name) => name.endsWith('.ldb'));
  } catch (_err) {
    return false;
  }
};

const hasStorageKeyInLevelDb = (dirPath, storageKey = '') => {
  const targetKey = String(storageKey || '').trim();
  if (!targetKey) return false;
  const levelDbDir = path.join(dirPath, 'Local Storage', 'leveldb');
  if (!fs.existsSync(levelDbDir)) return false;
  let files = [];
  try {
    files = fs
      .readdirSync(levelDbDir)
      .filter((name) => /\.(ldb|log)$/i.test(name))
      .map((name) => path.join(levelDbDir, name));
  } catch (_err) {
    return false;
  }
  if (!files.length) return false;
  try {
    const result = spawnSync('strings', ['-a', ...files], {
      encoding: 'utf8',
      maxBuffer: 64 * 1024 * 1024
    });
    const output = String(result?.stdout || '');
    if (!output) return false;
    if (output.includes(`\n${targetKey}\n`)) return true;
    return output.includes(targetKey);
  } catch (_err) {
    return false;
  }
};

const migrateLegacyUserData = () => {
  const currentUserData = app.getPath('userData');
  if (currentUserData === LEGACY_USER_DATA_DIR) return;
  if (!fs.existsSync(LEGACY_USER_DATA_DIR)) return;
  const legacyHasData = hasLevelDbData(LEGACY_USER_DATA_DIR);
  const currentHasData = hasLevelDbData(currentUserData);
  if (!legacyHasData) return;
  const legacyHasAvatarOrObjectData =
    hasStorageKeyInLevelDb(LEGACY_USER_DATA_DIR, 'nb_avatars_v1') || hasStorageKeyInLevelDb(LEGACY_USER_DATA_DIR, 'nb_objects_v1');
  const currentHasAvatarOrObjectData =
    hasStorageKeyInLevelDb(currentUserData, 'nb_avatars_v1') || hasStorageKeyInLevelDb(currentUserData, 'nb_objects_v1');
  const shouldFullMigrate = !currentHasData;
  const shouldOverlayLocalStorage = currentHasData && legacyHasAvatarOrObjectData && !currentHasAvatarOrObjectData;
  if (!shouldFullMigrate && !shouldOverlayLocalStorage) return;
  fs.mkdirSync(currentUserData, { recursive: true });
  const items = shouldFullMigrate ? ['Local Storage', 'Session Storage', 'cache_uploads'] : ['Local Storage'];
  items.forEach((name) => {
    const src = path.join(LEGACY_USER_DATA_DIR, name);
    const dest = path.join(currentUserData, name);
    if (!fs.existsSync(src)) return;
    if (fs.existsSync(dest)) {
      const backup = `${dest}.backup-${Date.now()}`;
      try {
        fs.cpSync(dest, backup, { recursive: true });
      } catch (_err) {}
      fs.rmSync(dest, { recursive: true, force: true });
    }
    fs.cpSync(src, dest, { recursive: true });
  });
  if (shouldOverlayLocalStorage) {
    console.log('[main] Recovered legacy Local Storage (avatars/objects) into current profile.');
  } else {
    console.log('[main] Migrated legacy user data to new app name folder.');
  }
};

const recoverLocalStorageArraySnapshotFromDir = (storageKey = '', userDataDir = '') => {
  const targetKey = String(storageKey || '').trim();
  if (!targetKey) return [];
  const baseDir = String(userDataDir || '').trim() || app.getPath('userData');
  const levelDbDir = path.join(baseDir, 'Local Storage', 'leveldb');
  if (!fs.existsSync(levelDbDir)) return [];
  let files = [];
  try {
    files = fs
      .readdirSync(levelDbDir)
      .filter((name) => /\.(ldb|log)$/i.test(name))
      .map((name) => path.join(levelDbDir, name));
  } catch (_err) {
    return [];
  }
  if (!files.length) return [];
  try {
    const result = spawnSync('strings', ['-a', ...files], {
      encoding: 'utf8',
      maxBuffer: 64 * 1024 * 1024
    });
    const output = String(result?.stdout || '');
    if (!output) return [];
    const lines = output.split(/\r?\n/);
    let best = [];
    let bestLength = 0;
    for (let index = 0; index < lines.length - 1; index += 1) {
      if (String(lines[index] || '').trim() !== targetKey) continue;
      const candidate = String(lines[index + 1] || '').trim();
      if (!candidate.startsWith('[')) continue;
      try {
        const parsed = JSON.parse(candidate);
        if (Array.isArray(parsed) && candidate.length > bestLength) {
          best = parsed;
          bestLength = candidate.length;
        }
      } catch (_err) {}
    }
    return best;
  } catch (_err) {
    return [];
  }
};

const recoverLocalStorageArraySnapshot = (storageKey = '') => {
  const targetKey = String(storageKey || '').trim();
  if (!targetKey) return [];
  const currentItems = recoverLocalStorageArraySnapshotFromDir(targetKey, app.getPath('userData'));
  if (Array.isArray(currentItems) && currentItems.length) return currentItems;
  if (app.getPath('userData') === LEGACY_USER_DATA_DIR) return currentItems;
  const legacyItems = recoverLocalStorageArraySnapshotFromDir(targetKey, LEGACY_USER_DATA_DIR);
  return Array.isArray(legacyItems) ? legacyItems : [];
};

const loadSavedProjectsFromDisk = () => {
  try {
    if (!fs.existsSync(SAVED_PROJECTS_FILE)) return [];
    const raw = fs.readFileSync(SAVED_PROJECTS_FILE, 'utf8');
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed : [];
  } catch (_err) {
    return [];
  }
};

const persistSavedProjectsToDisk = (projects = []) => {
  const list = Array.isArray(projects) ? projects : [];
  const dir = path.dirname(SAVED_PROJECTS_FILE);
  fs.mkdirSync(dir, { recursive: true });
  const tempFile = `${SAVED_PROJECTS_FILE}.tmp`;
  fs.writeFileSync(tempFile, JSON.stringify(list, null, 2), 'utf8');
  fs.renameSync(tempFile, SAVED_PROJECTS_FILE);
  return true;
};

const createWindow = () => {
  allowClose = false;
  mainWindow = new BrowserWindow({
    width: 1200,
    height: 900,
    webPreferences: {
      contextIsolation: true,
      preload: path.join(__dirname, 'preload.js')
    }
  });

  mainWindow.loadFile(path.join(__dirname, 'index.html'));
  if (mainWindow.webContents && typeof mainWindow.webContents.on === 'function') {
    mainWindow.webContents.on('render-process-gone', (_event, details) => {
      console.error('[main] render-process-gone:', details);
    });
    mainWindow.webContents.on('did-fail-load', (_event, code, description, validatedURL, isMainFrame) => {
      if (isMainFrame) {
        console.error('[main] did-fail-load:', { code, description, validatedURL });
      }
    });
  }

  mainWindow.on('close', (event) => {
    if (allowClose) return;
    event.preventDefault();
    if (!mainWindow?.webContents || mainWindow.webContents.isDestroyed()) {
      allowClose = true;
      mainWindow?.close();
      return;
    }
    mainWindow.webContents
      .executeJavaScript('window.__confirmAppClose?.()')
      .then((allow) => {
        if (allow === false) return;
        allowClose = true;
        mainWindow.close();
      })
      .catch(() => {
        allowClose = true;
        mainWindow.close();
      });
  });

  mainWindow.on('closed', () => {
    if (kieLogsBridgeWindow && !kieLogsBridgeWindow.isDestroyed()) {
      try {
        kieLogsBridgeWindow.destroy();
      } catch (_err) {}
    }
    kieLogsBridgeWindow = null;
    mainWindow = null;
  });
};

const stopHotReloadWatchers = () => {
  hotReloadWatchers.forEach((watcher) => {
    try {
      watcher.close();
    } catch (_err) {}
  });
  hotReloadWatchers = [];
  if (hotReloadTimer) {
    clearTimeout(hotReloadTimer);
    hotReloadTimer = null;
  }
};

const scheduleRendererReload = (reason = '') => {
  if (hotReloadTimer) clearTimeout(hotReloadTimer);
  hotReloadTimer = setTimeout(() => {
    hotReloadTimer = null;
    if (!mainWindow?.webContents || mainWindow.webContents.isDestroyed()) return;
    if (mainWindow.webContents.isLoading()) return;
    console.log(`[main] Hot reload renderer (${reason || 'file change'})`);
    mainWindow.webContents.reloadIgnoringCache();
  }, 180);
};

const startRendererHotReload = () => {
  if (app.isPackaged) return;
  stopHotReloadWatchers();
  const watchFiles = ['index.html', 'renderer.js', 'preload.js']
    .map((name) => path.join(__dirname, name))
    .filter((filePath) => fs.existsSync(filePath));
  watchFiles.forEach((filePath) => {
    try {
      const watcher = fs.watch(filePath, { persistent: true }, () => {
        scheduleRendererReload(path.basename(filePath));
      });
      hotReloadWatchers.push(watcher);
    } catch (err) {
      console.warn(`[main] Could not watch ${filePath}: ${err.message}`);
    }
  });
};

const sendToRenderer = (channel, payload) => {
  if (!mainWindow?.webContents || mainWindow.webContents.isDestroyed()) return;
  mainWindow.webContents.send(channel, payload);
};

const createAppMenu = () => {
  const isMac = process.platform === 'darwin';
  const template = [
    ...(isMac
      ? [
          {
            label: app.name,
            submenu: [{ role: 'about' }, { type: 'separator' }, { role: 'quit' }]
          }
        ]
      : []),
    {
      label: 'File',
      submenu: [
        {
          label: 'Save',
          accelerator: 'CmdOrCtrl+S',
          click: () => sendToRenderer('menu-save')
        },
        { type: 'separator' },
        isMac ? { role: 'close' } : { role: 'quit' }
      ]
    },
    { role: 'editMenu' },
    { role: 'viewMenu' },
    { role: 'windowMenu' }
  ];
  Menu.setApplicationMenu(Menu.buildFromTemplate(template));
};

app.whenReady().then(() => {
  migrateLegacyUserData();
  createWindow();
  startRendererHotReload();
  createAppMenu();

  app.on('activate', () => {
    if (BrowserWindow.getAllWindows().length === 0) {
      createWindow();
    }
  });
});

app.on('window-all-closed', () => {
  stopHotReloadWatchers();
  if (process.platform !== 'darwin') {
    app.quit();
  }
});

app.on('before-quit', () => {
  try {
    activeComfyTunnel?.child?.kill('SIGTERM');
  } catch (_err) {}
  activeComfyTunnel = null;
});

ipcMain.on('app-close-response', (_event, payload = {}) => {
  const allow = !!payload.allow;
  if (!allow || !mainWindow) return;
  allowClose = true;
  mainWindow.close();
});

const waitForBrowserWindowLoad = (win, { timeoutMs = 45_000, onProgress = null } = {}) =>
  new Promise((resolve, reject) => {
    if (!win || win.isDestroyed()) {
      reject(new Error('Kie logs window is unavailable.'));
      return;
    }
    const contents = win.webContents;
    if (!contents || contents.isDestroyed()) {
      reject(new Error('Kie logs web contents is unavailable.'));
      return;
    }

    const isLoading = () => {
      if (!contents || contents.isDestroyed()) return false;
      if (typeof contents.isLoadingMainFrame === 'function') {
        return contents.isLoadingMainFrame();
      }
      return contents.isLoading();
    };

    const isAtLogsUrl = () => {
      const currentUrl = String(contents.getURL?.() || '').trim();
      return /^https:\/\/kie\.ai\/logs/i.test(currentUrl);
    };

    let domReadySeen = false;
    let uiProbeTimer = null;
    let bootstrapProbeTimeout = null;
    let uiProbeInFlight = false;
    let uiProbeCount = 0;
    let lastProbeLogAt = 0;
    let settled = false;
    let cleanup = () => {};

    const settleResolve = () => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve();
    };

    const settleReject = (err) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err);
    };

    if (!isLoading()) {
      try {
        onProgress?.({
          step: 'window-load-skip',
          status: 'done',
          detail: 'Window is already loaded.',
          meta: { currentUrl: String(contents.getURL?.() || '').trim() }
        });
      } catch (_err) {}
      settleResolve();
      return;
    }

    let timeoutId = null;
    cleanup = () => {
      if (timeoutId) {
        clearTimeout(timeoutId);
        timeoutId = null;
      }
      if (domReadySettleTimer) {
        clearTimeout(domReadySettleTimer);
        domReadySettleTimer = null;
      }
      if (uiProbeTimer) {
        clearInterval(uiProbeTimer);
        uiProbeTimer = null;
      }
      if (bootstrapProbeTimeout) {
        clearTimeout(bootstrapProbeTimeout);
        bootstrapProbeTimeout = null;
      }
      contents.removeListener('did-finish-load', onFinish);
      contents.removeListener('did-fail-load', onFail);
      contents.removeListener('dom-ready', onDomReady);
      contents.removeListener('destroyed', onDestroyed);
    };

    const onFinish = () => {
      try {
        onProgress?.({
          step: 'window-load-finish',
          status: 'done',
          detail: 'did-finish-load received from hidden kie logs window.',
          meta: { currentUrl: String(contents.getURL?.() || '').trim() }
        });
      } catch (_err) {}
      settleResolve();
    };

    let domReadySettleTimer = null;
    const runUiProbe = async ({ forceLog = false } = {}) => {
      if (uiProbeInFlight || settled || !contents || contents.isDestroyed()) return;
      uiProbeInFlight = true;
      try {
        const probe = await probeKieLogsUiReady(contents);
        uiProbeCount += 1;
        const now = Date.now();
        const shouldLog = forceLog || now - lastProbeLogAt > 1400;
        if (shouldLog) {
          lastProbeLogAt = now;
          try {
            const s = probe?.signals || {};
            onProgress?.({
              step: 'window-ui-probe',
              status: probe?.ready ? 'done' : 'active',
              detail: probe?.ready
                ? 'Logs UI ready signals detected.'
                : 'Waiting for logs UI signals (pagination/rows/result/task hints).',
              meta: {
                probeCount: uiProbeCount,
                reason: String(probe?.reason || ''),
                pagination: !!s.pagination,
                goToInput: !!s.goToInput,
                visibleRows: Number(s.visibleRows || 0),
                resultButtons: Number(s.resultButtons || 0),
                taskHints: !!s.taskHints,
                hexTaskToken: !!s.hexTaskToken
              }
            });
          } catch (_err) {}
        }
        if (probe?.ready) {
          try {
            onProgress?.({
              step: 'window-ui-ready',
              status: 'done',
              detail: 'Proceeding because logs UI became usable (no full-load wait).',
              meta: {
                probeCount: uiProbeCount,
                signals: probe?.signals || {}
              }
            });
          } catch (_err) {}
          settleResolve();
        }
      } finally {
        uiProbeInFlight = false;
      }
    };

    const onDomReady = () => {
      domReadySeen = true;
      const currentUrl = String(contents.getURL?.() || '').trim();
      try {
        onProgress?.({
          step: 'window-dom-ready',
          status: 'done',
          detail: 'dom-ready received from hidden kie logs window.',
          meta: { currentUrl }
        });
      } catch (_err) {}

      if (!isAtLogsUrl()) return;
      startUiProbeLoop('dom-ready');
      if (domReadySettleTimer) clearTimeout(domReadySettleTimer);
      domReadySettleTimer = setTimeout(() => {
        if (!contents || contents.isDestroyed()) return;
        const finalUrl = String(contents.getURL?.() || '').trim();
        if (!/^https:\/\/kie\.ai\/logs/i.test(finalUrl)) return;
        try {
          onProgress?.({
            step: 'window-dom-ready-usable',
            status: 'done',
            detail: 'Using dom-ready logs page state without waiting for full load completion.',
            meta: { finalUrl, stillLoadingMainFrame: !!isLoading() }
          });
        } catch (_err) {}
        settleResolve();
      }, 320);
    };

    const startUiProbeLoop = (reason = 'unknown') => {
      if (settled) return;
      if (uiProbeTimer) return;
      try {
        onProgress?.({
          step: 'window-ui-probe-start',
          status: 'active',
          detail: `Starting logs UI probe loop (${reason}).`,
          meta: { reason }
        });
      } catch (_err) {}
      runUiProbe({ forceLog: true }).catch(() => {});
      uiProbeTimer = setInterval(() => {
        runUiProbe().catch(() => {});
      }, 260);
    };

    const onFail = (_event, errorCode, errorDescription, validatedURL, isMainFrame) => {
      if (isMainFrame === false) return;
      const desc = String(errorDescription || '').trim();
      const isAbort = Number(errorCode) === -3 || /ERR_ABORTED/i.test(desc);
      if (isAbort) {
        const currentUrl = String(contents.getURL?.() || '').trim();
        const atLogs = /^https:\/\/kie\.ai\/logs/i.test(currentUrl);
        if (atLogs && (!isLoading() || domReadySeen)) {
          try {
            onProgress?.({
              step: 'window-load-abort-resolved',
              status: 'done',
              detail: domReadySeen
                ? 'Received ERR_ABORTED; proceeding because logs page reached dom-ready.'
                : 'Received ERR_ABORTED but logs page is already ready.',
              meta: { currentUrl, domReadySeen }
            });
          } catch (_err) {}
          settleResolve();
          return;
        }
        if (atLogs) {
          startUiProbeLoop('abort-at-logs');
        }
        return;
      }
      try {
        onProgress?.({
          step: 'window-load-failed',
          status: 'error',
          detail: `did-fail-load (${errorCode}): ${String(errorDescription || 'Unknown error')}`,
          meta: { validatedURL: String(validatedURL || ''), errorCode: Number(errorCode || 0) }
        });
      } catch (_err) {}
      settleReject(new Error(`Failed to load ${validatedURL || KIE_LOGS_URL}: ${errorDescription || errorCode || 'error'}`));
    };

    const onDestroyed = () => {
      try {
        onProgress?.({
          step: 'window-destroyed',
          status: 'error',
          detail: 'Kie logs web contents was destroyed during load.'
        });
      } catch (_err) {}
      settleReject(new Error('Kie logs web contents was destroyed while loading.'));
    };

    contents.on('did-finish-load', onFinish);
    contents.on('did-fail-load', onFail);
    contents.on('dom-ready', onDomReady);
    contents.once('destroyed', onDestroyed);
    if (isAtLogsUrl()) {
      startUiProbeLoop('initial-at-logs');
    } else {
      bootstrapProbeTimeout = setTimeout(() => {
        if (settled) return;
        if (isAtLogsUrl()) {
          startUiProbeLoop('delayed-at-logs');
        }
      }, 220);
    }
    timeoutId = setTimeout(() => {
      const currentUrl = String(contents.getURL?.() || '').trim();
      const atLogs = /^https:\/\/kie\.ai\/logs/i.test(currentUrl);
      if (atLogs && domReadySeen) {
        try {
          onProgress?.({
            step: 'window-load-timeout-usable',
            status: 'done',
            detail: 'Timeout reached, but logs page is usable (dom-ready at /logs).',
            meta: { currentUrl, domReadySeen }
          });
        } catch (_err) {}
        settleResolve();
        return;
      }
      if (atLogs) {
        runUiProbe({ forceLog: true })
          .then(() => {
            if (settled) return;
            const nextUrl = String(contents.getURL?.() || '').trim();
            try {
              onProgress?.({
                step: 'window-load-timeout-soft',
                status: 'done',
                detail: 'Timeout hit; continuing with current logs page state and allowing query fallback.',
                meta: { currentUrl: nextUrl, domReadySeen, atLogs }
              });
            } catch (_err) {}
            settleResolve();
          })
          .catch(() => {
            if (settled) return;
            settleReject(new Error('Timed out loading kie.ai/logs.'));
          });
        return;
      }
      try {
        onProgress?.({
          step: 'window-load-timeout',
          status: 'error',
          detail: `Timed out waiting for kie.ai/logs after ${Math.max(5_000, Number(timeoutMs) || 45_000)}ms.`,
          meta: { currentUrl, domReadySeen, atLogs }
        });
      } catch (_err) {}
      settleReject(new Error('Timed out loading kie.ai/logs.'));
    }, Math.max(5_000, Number(timeoutMs) || 45_000));
  });

const isKieLoadAbortError = (err) => {
  const message = String(err?.message || err || '').trim();
  return /ERR_ABORTED|\(-3\)/i.test(message);
};

const ensureKieLogsWindowLoaded = async (win, { timeoutMs = 60_000, onProgress = null } = {}) => {
  if (!win || win.isDestroyed()) {
    throw new Error('Kie logs window is unavailable.');
  }
  const contents = win.webContents;
  if (!contents || contents.isDestroyed()) {
    throw new Error('Kie logs web contents is unavailable.');
  }
  const currentUrl = String(contents.getURL?.() || '').trim();
  const atLogs = /^https:\/\/kie\.ai\/logs/i.test(currentUrl);
  try {
    onProgress?.({
      step: 'window-check',
      status: 'active',
      detail: atLogs ? 'Hidden window is already at kie.ai/logs.' : 'Hidden window not at kie.ai/logs yet.',
      meta: { currentUrl }
    });
  } catch (_err) {}
  if (!atLogs) {
    try {
      onProgress?.({
        step: 'window-load-url',
        status: 'active',
        detail: `Loading URL in hidden window: ${KIE_LOGS_URL}`
      });
    } catch (_err) {}
    try {
      await win.loadURL(KIE_LOGS_URL);
      try {
        onProgress?.({
          step: 'window-load-dispatched',
          status: 'done',
          detail: 'loadURL dispatched successfully.'
        });
      } catch (_err) {}
    } catch (err) {
      if (!isKieLoadAbortError(err)) throw err;
      try {
        onProgress?.({
          step: 'window-load-aborted',
          status: 'active',
          detail: 'loadURL returned ERR_ABORTED, waiting for page readiness.'
        });
      } catch (_err) {}
    }
  }
  await waitForBrowserWindowLoad(win, { timeoutMs, onProgress });
  try {
    onProgress?.({
      step: 'window-ready',
      status: 'done',
      detail: 'Hidden kie logs window is ready.',
      meta: { finalUrl: String(contents.getURL?.() || '').trim() }
    });
  } catch (_err) {}
  return win;
};

const extractBearerTokenFromHeaders = (headers = {}) => {
  const keys = Object.keys(headers || {});
  for (const key of keys) {
    if (String(key || '').toLowerCase() !== 'authorization') continue;
    const raw = headers[key];
    const value = Array.isArray(raw) ? String(raw[0] || '') : String(raw || '');
    const match = value.match(/bearer\s+([A-Za-z0-9._-]{16,})/i);
    if (match && match[1]) return String(match[1]).trim();
  }
  return '';
};

const ensureKieLogsAuthCapture = () => {
  if (kieLogsAuthCaptureBound) return;
  const authSession = session.fromPartition(KIE_LOGS_AUTH_PARTITION);
  if (!authSession?.webRequest) return;
  authSession.webRequest.onBeforeSendHeaders(
    {
      urls: ['*://api.kie.ai/*', '*://kie.ai/*', '*://*.kie.ai/*']
    },
    (details, callback) => {
      try {
        const token = extractBearerTokenFromHeaders(details?.requestHeaders || {});
        if (token) {
          kieLogsLastBearerToken = token;
        }
      } catch (_err) {}
      callback({ requestHeaders: details.requestHeaders });
    }
  );
  kieLogsAuthCaptureBound = true;
};

const ensureKieLogsBridgeWindow = async ({ onProgress = null } = {}) => {
  ensureKieLogsAuthCapture();
  try {
    onProgress?.({
      step: 'auth-capture-ready',
      status: 'done',
      detail: 'Authorization header capture listener is ready.'
    });
  } catch (_err) {}
  if (kieLogsBridgeEnsureInFlight) {
    try {
      onProgress?.({
        step: 'bridge-wait-inflight',
        status: 'active',
        detail: 'A hidden window setup is already running. Waiting for it to finish.'
      });
    } catch (_err) {}
    return kieLogsBridgeEnsureInFlight;
  }
  kieLogsBridgeEnsureInFlight = (async () => {
    if (kieLogsBridgeWindow && !kieLogsBridgeWindow.isDestroyed()) {
      try {
        onProgress?.({
          step: 'bridge-reuse',
          status: 'active',
          detail: 'Reusing existing hidden kie logs window.'
        });
      } catch (_err) {}
      if (KIE_LOGS_BRIDGE_VISIBLE) {
        try {
          kieLogsBridgeWindow.show();
          kieLogsBridgeWindow.focus();
          onProgress?.({
            step: 'bridge-visible',
            status: 'done',
            detail: 'Bridge window is visible for live load/debug.'
          });
        } catch (_err) {}
      }
      await ensureKieLogsWindowLoaded(kieLogsBridgeWindow, { timeoutMs: 60_000, onProgress });
      return kieLogsBridgeWindow;
    }

    try {
      onProgress?.({
        step: 'bridge-create',
        status: 'active',
        detail: 'Creating hidden Electron window for kie.ai logs session.'
      });
    } catch (_err) {}
    const bridge = new BrowserWindow({
      show: !!KIE_LOGS_BRIDGE_VISIBLE,
      skipTaskbar: !KIE_LOGS_BRIDGE_VISIBLE,
      autoHideMenuBar: true,
      width: 1360,
      height: 920,
      webPreferences: {
        partition: KIE_LOGS_AUTH_PARTITION,
        contextIsolation: true,
        sandbox: true,
        nodeIntegration: false
      }
    });
    try {
      onProgress?.({
        step: 'bridge-created',
        status: 'done',
        detail: 'Electron bridge window created.'
      });
    } catch (_err) {}
    if (KIE_LOGS_BRIDGE_VISIBLE) {
      try {
        bridge.show();
        bridge.focus();
        onProgress?.({
          step: 'bridge-visible',
          status: 'done',
          detail: 'Bridge window is visible for live load/debug.'
        });
      } catch (_err) {}
    }
    bridge.on('closed', () => {
      if (kieLogsBridgeWindow === bridge) {
        kieLogsBridgeWindow = null;
      }
    });

    kieLogsBridgeWindow = bridge;
    await ensureKieLogsWindowLoaded(bridge, { timeoutMs: 60_000, onProgress });
    return bridge;
  })();
  try {
    return await kieLogsBridgeEnsureInFlight;
  } finally {
    kieLogsBridgeEnsureInFlight = null;
  }
};

const disposeKieLogsBridgeWindow = ({ reason = '' } = {}) => {
  const why = String(reason || '').trim();
  try {
    if (kieLogsBridgeWindow && !kieLogsBridgeWindow.isDestroyed()) {
      kieLogsBridgeWindow.destroy();
    }
  } catch (_err) {}
  kieLogsBridgeWindow = null;
  if (why) {
    console.warn('[KieLogs] bridge:disposed', { reason: why });
  }
};

const normalizeKieLogsQueryPayload = (payload = {}) => {
  const toInt = (value, fallback) => {
    const parsed = Number.parseInt(String(value ?? ''), 10);
    if (!Number.isFinite(parsed)) return fallback;
    return parsed;
  };
  const pageNum = Math.max(1, toInt(payload.pageNum, 1));
  const pageSize = Math.max(1, Math.min(100, toInt(payload.pageSize, 10)));
  const maxScrollSteps = Math.max(40, Math.min(400, toInt(payload.maxScrollSteps, 220)));
  const waitMs = Math.max(120, Math.min(1600, toInt(payload.waitMs, 280)));
  const fastRowsOnly = payload?.fastRowsOnly !== false;

  return {
    pageNum,
    pageSize,
    maxScrollSteps,
    waitMs,
    fastRowsOnly
  };
};

const runKieLogsQueryInWebContents = async (webContents, payload = {}, { sender = null } = {}) => {
  if (!webContents || webContents.isDestroyed()) {
    throw new Error('Kie logs web contents is unavailable.');
  }
  const safePayload = normalizeKieLogsQueryPayload(payload);
  const startedAt = Date.now();
  console.info('[KieLogs] query:start', safePayload);
  const scriptPayload = {
    ...safePayload,
    seedBearerToken: String(kieLogsLastBearerToken || '').trim()
  };
  const script = `(() => {
    const input = ${JSON.stringify(scriptPayload)};
    const pageNum = Math.max(1, Number(input.pageNum) || 1);
    const pageSize = Math.max(1, Number(input.pageSize) || 10);
    const targetCount = (pageNum + 1) * pageSize;
    const maxScrollSteps = Math.max(40, Number(input.maxScrollSteps) || 220);
    const waitMs = Math.max(120, Number(input.waitMs) || 280);
    const fastRowsOnly = !!input.fastRowsOnly;
    const debug = [];
    const GLOBAL_DEBUG_KEY = '__kieScrapeDebugBuffer';
    try {
      window[GLOBAL_DEBUG_KEY] = [];
    } catch (_err) {}
    const pushDebug = (event, details = {}) => {
      try {
        const entry = {
          at: Date.now(),
          event: String(event || '').slice(0, 120)
        };
        if (details && typeof details === 'object') {
          entry.details = details;
          Object.assign(entry, details);
        }
        debug.push(entry);
        if (debug.length > 240) debug.shift();
        try {
          if (!Array.isArray(window[GLOBAL_DEBUG_KEY])) window[GLOBAL_DEBUG_KEY] = [];
          window[GLOBAL_DEBUG_KEY].push(entry);
          if (window[GLOBAL_DEBUG_KEY].length > 420) window[GLOBAL_DEBUG_KEY].shift();
        } catch (_err) {}
        try {
          console.info('[KieScrape] ' + JSON.stringify(entry));
        } catch (_err) {}
      } catch (_err) {}
    };
    pushDebug('start', { pageNum, pageSize, maxScrollSteps, waitMs, fastRowsOnly });

    const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
    const toText = (value) => String(value || '').replace(/\\s+/g, ' ').trim();
    const isHttpUrl = (value) => /^https?:\\/\\//i.test(String(value || '').trim());
    const isMediaLikeUrl = (value) => {
      const text = String(value || '').toLowerCase().trim();
      if (!text || !isHttpUrl(text)) return false;
      if (/\\.(png|jpe?g|webp|avif|gif|bmp|svg|mp4|mov|webm|mkv|m4v|mp3|wav|ogg|m4a)(\\?|$)/i.test(text)) {
        return true;
      }
      return /(tempfile\\.aiquickdraw|file\\.a|cdn|oss|result|output|image|video|media|download)/i.test(text);
    };
    const mediaPriority = (value) => {
      const text = String(value || '').toLowerCase().trim();
      if (!text) return -999;
      let score = 0;
      if (/tempfile\\.aiquickdraw/.test(text)) score += 70;
      if (/(result|output|download|generated|preview|display|show)/.test(text)) score += 35;
      if (/(image|img|video|media|oss|cdn|file\\.)/.test(text)) score += 10;
      if (/(input|source|reference|original|upload|prompt)/.test(text)) score -= 28;
      if (/(logo|icon|favicon|avatar|cookie|tracking|analytics|clarity|google)/.test(text)) score -= 45;
      return score;
    };
    const isInputLikeUrl = (value) =>
      /(input|source|reference|original|upload|prompt|mask|control|init|thumbnail|thumb|origin)/i.test(
        String(value || '').toLowerCase()
      );
    const sortMediaUrls = (urls = []) =>
      Array.from(new Set(Array.isArray(urls) ? urls : []))
        .filter((url) => isMediaLikeUrl(url))
        .sort((a, b) => mediaPriority(b) - mediaPriority(a));
    const hashText = (value) => {
      const text = String(value || '');
      let hash = 0;
      for (let i = 0; i < text.length; i += 1) {
        hash = (hash * 31 + text.charCodeAt(i)) >>> 0;
      }
      return String(hash);
    };

    const extractUrlsFromText = (text = '') => {
      const out = [];
      const seen = new Set();
      const matches = String(text || '').match(/https?:\\/\\/[^\\s"'<>]+/gi) || [];
      matches.forEach((match) => {
        const cleaned = String(match || '').replace(/[),.;]+$/g, '').trim();
        if (!cleaned || !isMediaLikeUrl(cleaned) || seen.has(cleaned)) return;
        seen.add(cleaned);
        out.push(cleaned);
      });
      return out;
    };

    const extractUrlsFromElement = (el) => {
      const out = [];
      const seen = new Set();
      const push = (raw) => {
        const text = toText(raw);
        if (!text) return;
        if (isMediaLikeUrl(text) && !seen.has(text)) {
          seen.add(text);
          out.push(text);
        }
        extractUrlsFromText(text).forEach((url) => {
          if (!seen.has(url)) {
            seen.add(url);
            out.push(url);
          }
        });
      };

      ['src', 'href', 'poster', 'data-src', 'data-original', 'data-url', 'data-image', 'data-media'].forEach(
        (attr) => {
          try {
            el.querySelectorAll('[' + attr + ']').forEach((node) => push(node.getAttribute(attr)));
          } catch (_err) {}
        }
      );
      try {
        el.querySelectorAll('source[src]').forEach((node) => push(node.getAttribute('src')));
      } catch (_err) {}
      try {
        el.querySelectorAll('[srcset]').forEach((node) => {
          const srcset = String(node.getAttribute('srcset') || '');
          srcset.split(',').forEach((part) => {
            const first = toText(part).split(/\\s+/)[0] || '';
            push(first);
          });
        });
      } catch (_err) {}

      try {
        el.querySelectorAll('*').forEach((node) => {
          const inline = String((node.getAttribute && node.getAttribute('style')) || '');
          if (!inline || !/background-image/i.test(inline)) return;
          const re = /url\\((['"]?)(.*?)\\1\\)/gi;
          let match = null;
          while ((match = re.exec(inline))) {
            if (match && match[2]) push(match[2]);
          }
        });
      } catch (_err) {}

      push(el.innerText || el.textContent || '');
      return sortMediaUrls(out);
    };

    const normalizeTaskIdCandidate = (value = '') => {
      const text = toText(value);
      if (!text) return '';

      const hexMatches = text.toLowerCase().match(/[0-9a-f]{24,64}/g) || [];
      if (hexMatches.length) {
        const counts = new Map();
        hexMatches.forEach((hex) => counts.set(hex, (counts.get(hex) || 0) + 1));
        const sorted = [...counts.entries()].sort((a, b) => {
          if (b[1] !== a[1]) return b[1] - a[1];
          return String(b[0] || '').length - String(a[0] || '').length;
        });
        const bestHex = toText(sorted[0]?.[0] || '');
        if (bestHex) return bestHex;
      }

      const taskPrefixed = text.match(/\\b(task[_-]?[A-Za-z0-9_-]{6,})\\b/i);
      if (taskPrefixed && taskPrefixed[1]) {
        const candidate = toText(taskPrefixed[1]);
        if (candidate && !/^task-\\d{10,}$/i.test(candidate)) return candidate;
      }

      const compact = text.replace(/^[^A-Za-z0-9_-]+|[^A-Za-z0-9_-]+$/g, '');
      if (!compact) return '';
      if (compact.length < 6 || compact.length > 140) return '';
      if (/\\s/.test(compact)) return '';
      if (!/^[A-Za-z0-9_-]+$/.test(compact)) return '';
      if (/^task-\\d{10,}$/i.test(compact)) return '';
      return compact;
    };

    const extractTaskId = (text = '', el = null) => {
      const source = toText(text);
      const patterns = [
        /task\\s*id\\s*[:#]?\\s*([A-Za-z0-9_-]{6,})/i,
        /\\b([0-9a-f]{24,})\\b/i,
        /\\b([A-Za-z0-9]{8,}-[A-Za-z0-9_-]{8,})\\b/i
      ];
      for (const pattern of patterns) {
        const match = source.match(pattern);
        if (match && match[1]) {
          const normalized = normalizeTaskIdCandidate(match[1]);
          if (normalized) return normalized;
        }
      }
      if (el) {
        const attrHints = ['data-key', 'data-id', 'data-row-key', 'data-task-id', 'id'];
        for (const attr of attrHints) {
          const candidate = normalizeTaskIdCandidate(el.getAttribute ? el.getAttribute(attr) : '');
          if (candidate.length >= 6) return candidate;
        }
      }
      return normalizeTaskIdCandidate(source);
    };

    const extractStatus = (text = '') => {
      const source = toText(text).toLowerCase();
      if (!source) return 'unknown';
      if (/(success|succeeded|completed|done)/i.test(source)) return 'success';
      if (/(fail|error|failed|denied)/i.test(source)) return 'fail';
      if (/(processing|running|generating|waiting|queue|pending)/i.test(source)) return 'processing';
      return 'unknown';
    };

    const extractTimeMs = (text = '') => {
      const source = toText(text);
      if (!source) return 0;
      const patterns = [
        /(20\\d{2}[\\/\\-]\\d{1,2}[\\/\\-]\\d{1,2}\\s+\\d{1,2}:\\d{2}:\\d{2})/,
        /(20\\d{2}[\\/\\-]\\d{1,2}[\\/\\-]\\d{1,2}\\s+\\d{1,2}:\\d{2})/
      ];
      for (const pattern of patterns) {
        const match = source.match(pattern);
        if (!match || !match[1]) continue;
        const normalized = match[1].replace(/\\//g, '-');
        const parsed = Date.parse(normalized);
        if (Number.isFinite(parsed)) return parsed;
      }
      return 0;
    };

    const extractPrompt = (el, text = '') => {
      const source = toText(text);
      const lower = source.toLowerCase();
      const promptIdx = lower.indexOf('prompt');
      if (promptIdx >= 0) {
        const tail = source.slice(promptIdx).replace(/^prompt\\s*:?\\s*/i, '').trim();
        if (tail.length >= 8) return tail.slice(0, 1200);
      }
      const lines = source
        .split(/\\n+/)
        .map((line) => toText(line))
        .filter(Boolean)
        .filter((line) => !/^task\\s*id\\b/i.test(line))
        .filter((line) => !/^(success|processing|waiting|queue|fail|failed)\\b/i.test(line));
      const longLine = lines.find((line) => line.length >= 25);
      if (longLine) return longLine.slice(0, 1200);
      const title = toText(el?.querySelector?.('img')?.getAttribute?.('alt') || '');
      return title.slice(0, 1200);
    };

    const collectUrlsFromAny = (...values) => {
      const out = [];
      const seen = new Set();
      const queue = [...values];
      while (queue.length) {
        const current = queue.shift();
        if (!current) continue;
        if (typeof current === 'string') {
          const trimmed = current.trim();
          if (!trimmed) continue;
          const embedded = trimmed.match(/https?:\\/\\/[^\\s"'<>]+/gi) || [];
          embedded.forEach((candidate) => {
            const normalized = toText(candidate).replace(/[),.;]+$/g, '');
            if (!normalized || !isMediaLikeUrl(normalized) || seen.has(normalized)) return;
            seen.add(normalized);
            out.push(normalized);
          });
          if (isMediaLikeUrl(trimmed) && !seen.has(trimmed)) {
            seen.add(trimmed);
            out.push(trimmed);
          }
          if (trimmed[0] === '{' || trimmed[0] === '[') {
            try {
              queue.push(JSON.parse(trimmed));
            } catch (_err) {}
          }
          continue;
        }
        if (Array.isArray(current)) {
          queue.push(...current);
          continue;
        }
        if (typeof current === 'object') {
          queue.push(
            current.resultUrls,
            current.result_urls,
            current.urls,
            current.mediaUrls,
            current.media_urls,
            current.downloadUrl,
            current.download_url,
            current.url,
            current.data,
            current.output,
            current.result,
            current.resultJson,
            current.result_json,
            ...Object.values(current)
          );
        }
      }
      return sortMediaUrls(out);
    };

    const isTempfileUrl = (value) => /https?:\\/\\/tempfile\\.aiquickdraw\\.com\\//i.test(String(value || '').trim());

    const ensureNetworkMediaCapture = () => {
      const KEY = '__nb_kie_network_media_capture_v1';
      if (window[KEY] && typeof window[KEY].snapshot === 'function') {
        return window[KEY];
      }
      const state = {
        entries: [],
        entrySet: new Set(),
        taskMap: new Map(),
        maxEntries: 2400
      };
      const normalizeUrl = (raw) => toText(raw).replace(/[),.;]+$/g, '');
      const toTaskId = (raw) => normalizeTaskIdCandidate(raw);
      const extractTaskIdsFromText = (raw = '') => {
        const source = String(raw || '');
        if (!source) return [];
        const out = new Set();
        const patterns = [
          /(?:taskId|task_id)\\s*[:=]\\s*["']?([A-Za-z0-9_-]{6,})/gi,
          /[?&]taskId=([A-Za-z0-9_-]{6,})/gi,
          /\\btask\\s*id\\s*[:#]?\\s*([A-Za-z0-9_-]{6,})/gi
        ];
        patterns.forEach((pattern) => {
          let match = null;
          while ((match = pattern.exec(source))) {
            if (match && match[1]) out.add(toTaskId(match[1]));
          }
        });
        const fallback = extractTaskId(source);
        if (fallback) out.add(toTaskId(fallback));
        return Array.from(out).filter(Boolean);
      };
      const trackUrl = (rawUrl, taskId = '', source = '') => {
        const url = normalizeUrl(rawUrl);
        if (!url || !isMediaLikeUrl(url)) return;
        const safeTaskId = toTaskId(taskId);
        const key = safeTaskId ? safeTaskId + '|' + url : '|' + url;
        if (state.entrySet.has(key)) return;
        state.entrySet.add(key);
        state.entries.push({
          url,
          taskId: safeTaskId,
          source: toText(source),
          at: Date.now()
        });
        if (safeTaskId) {
          if (!state.taskMap.has(safeTaskId)) state.taskMap.set(safeTaskId, new Set());
          state.taskMap.get(safeTaskId).add(url);
        }
        if (state.entries.length > state.maxEntries) {
          const removed = state.entries.splice(0, state.entries.length - state.maxEntries);
          removed.forEach((item) => {
            const removedKey = (item.taskId ? item.taskId : '') + '|' + item.url;
            state.entrySet.delete(removedKey);
          });
        }
      };
      const captureFromAny = (value, hintTaskId = '', source = '') => {
        const hinted = toTaskId(hintTaskId);
        const taskIds = new Set(hinted ? [hinted] : []);
        const queue = [value];
        let safety = 0;
        while (queue.length && safety < 600) {
          safety += 1;
          const current = queue.shift();
          if (!current) continue;
          if (typeof current === 'string') {
            const text = String(current);
            extractTaskIdsFromText(text).forEach((taskId) => taskIds.add(taskId));
            extractUrlsFromText(text).forEach((url) => {
              if (taskIds.size) {
                taskIds.forEach((taskId) => trackUrl(url, taskId, source));
              } else {
                trackUrl(url, '', source);
              }
            });
            if (text[0] === '{' || text[0] === '[') {
              try {
                queue.push(JSON.parse(text));
              } catch (_err) {}
            }
            continue;
          }
          if (Array.isArray(current)) {
            current.forEach((item) => queue.push(item));
            continue;
          }
          if (typeof current === 'object') {
            queue.push(...Object.values(current));
          }
        }
      };
      const snapshot = () => new Set(state.entries.map((entry) => entry.url));
      const diff = (beforeSet = new Set(), taskId = '') => {
        const safeTaskId = toTaskId(taskId);
        const out = [];
        const seen = new Set();
        const push = (raw) => {
          const url = normalizeUrl(raw);
          if (!url || seen.has(url) || (beforeSet && beforeSet.has(url))) return;
          seen.add(url);
          out.push(url);
        };
        if (safeTaskId && state.taskMap.has(safeTaskId)) {
          state.taskMap.get(safeTaskId).forEach((url) => push(url));
        }
        for (let i = state.entries.length - 1; i >= 0; i -= 1) {
          const entry = state.entries[i];
          if (!entry || !entry.url) continue;
          if (safeTaskId && entry.taskId && entry.taskId !== safeTaskId) continue;
          if (safeTaskId && !entry.taskId && !isTempfileUrl(entry.url)) continue;
          push(entry.url);
        }
        return sortMediaUrls(out);
      };
      const byTask = (taskId = '') => {
        const safeTaskId = toTaskId(taskId);
        if (!safeTaskId || !state.taskMap.has(safeTaskId)) return [];
        return sortMediaUrls(Array.from(state.taskMap.get(safeTaskId)));
      };
      const api = {
        snapshot,
        diff,
        byTask,
        captureFromAny,
        trackUrl,
        state
      };

      if (!window.__nb_kie_capture_fetch_patched && typeof window.fetch === 'function') {
        const nativeFetch = window.fetch.bind(window);
        window.fetch = async (...args) => {
          const requestRef = args[0];
          const requestUrl = toText(
            typeof requestRef === 'string'
              ? requestRef
              : requestRef?.url || ''
          );
          const bodyHint = toText(args?.[1]?.body || '');
          const taskHint = extractTaskId(requestUrl) || extractTaskId(bodyHint);
          try {
            api.captureFromAny(requestUrl, taskHint, 'fetch-request');
            if (bodyHint) api.captureFromAny(bodyHint, taskHint, 'fetch-body');
          } catch (_err) {}
          const response = await nativeFetch(...args);
          try {
            api.captureFromAny(response?.url || '', taskHint, 'fetch-response-url');
            const contentType = toText(response?.headers?.get?.('content-type') || '').toLowerCase();
            if (/json|text|javascript|xml/.test(contentType) || /result|task|record|job/i.test(requestUrl)) {
              const text = await response.clone().text().catch(() => '');
              if (text) api.captureFromAny(text, taskHint, 'fetch-response');
            }
          } catch (_err) {}
          return response;
        };
        window.__nb_kie_capture_fetch_patched = true;
      }

      if (!window.__nb_kie_capture_xhr_patched && window.XMLHttpRequest?.prototype) {
        const proto = window.XMLHttpRequest.prototype;
        const nativeOpen = proto.open;
        const nativeSend = proto.send;
        proto.open = function(method, url, ...rest) {
          this.__nb_kie_capture_url = toText(url || '');
          this.__nb_kie_capture_method = toText(method || '');
          return nativeOpen.call(this, method, url, ...rest);
        };
        proto.send = function(body) {
          const requestUrl = toText(this.__nb_kie_capture_url || '');
          const bodyHint = toText(body || '');
          const taskHint = extractTaskId(requestUrl) || extractTaskId(bodyHint);
          try {
            api.captureFromAny(requestUrl, taskHint, 'xhr-request');
            if (bodyHint) api.captureFromAny(bodyHint, taskHint, 'xhr-body');
          } catch (_err) {}
          try {
            this.addEventListener(
              'loadend',
              () => {
                try {
                  const responseUrl = toText(this.responseURL || requestUrl || '');
                  api.captureFromAny(responseUrl, taskHint, 'xhr-response-url');
                  const contentType = toText(this.getResponseHeader?.('content-type') || '').toLowerCase();
                  if (/json|text|javascript|xml/.test(contentType) || /result|task|record|job/i.test(requestUrl)) {
                    const text = typeof this.responseText === 'string' ? this.responseText : '';
                    if (text) api.captureFromAny(text, taskHint, 'xhr-response');
                  }
                } catch (_err) {}
              },
              { once: true }
            );
          } catch (_err) {}
          return nativeSend.call(this, body);
        };
        window.__nb_kie_capture_xhr_patched = true;
      }

      window[KEY] = api;
      return api;
    };

    const networkMediaCapture = ensureNetworkMediaCapture();

    const collectTempfileUrlsFromDocument = () => {
      const out = [];
      const seen = new Set();
      const push = (raw) => {
        const url = toText(raw).replace(/[),.;]+$/g, '');
        if (!url || !isTempfileUrl(url) || seen.has(url)) return;
        seen.add(url);
        out.push(url);
      };
      try {
        document
          .querySelectorAll(
            'a[href*="tempfile.aiquickdraw"],img[src*="tempfile.aiquickdraw"],video[src*="tempfile.aiquickdraw"],source[src*="tempfile.aiquickdraw"],[data-url*="tempfile.aiquickdraw"],[data-src*="tempfile.aiquickdraw"]'
          )
          .forEach((el) => {
            push(el.getAttribute && el.getAttribute('href'));
            push(el.getAttribute && el.getAttribute('src'));
            push(el.getAttribute && el.getAttribute('data-url'));
            push(el.getAttribute && el.getAttribute('data-src'));
            push(el.currentSrc || '');
          });
      } catch (_err) {}
      try {
        const html = String(document.documentElement?.outerHTML || '');
        const matches = html.match(/https?:\\/\\/tempfile\\.aiquickdraw\\.com\\/images\\/[^"'\\s<>]+/gi) || [];
        matches.forEach((url) => push(url));
      } catch (_err) {}
      return sortMediaUrls(out);
    };

    const collectAuthTokenCandidates = () => {
      const tokenSet = new Set();
      const pushToken = (raw) => {
        const text = toText(raw);
        if (!text) return;
        const bearerMatch = text.match(/bearer\\s+([A-Za-z0-9._-]{12,})/i);
        if (bearerMatch && bearerMatch[1]) {
          tokenSet.add(bearerMatch[1]);
          return;
        }
        if (/^https?:\\/\\//i.test(text)) return;
        if (/^[A-Za-z0-9._-]{24,}$/.test(text)) {
          tokenSet.add(text);
        }
      };
      pushToken(input.seedBearerToken || '');
      const readStorage = (storage) => {
        if (!storage) return;
        try {
          for (let i = 0; i < storage.length; i += 1) {
            const key = String(storage.key(i) || '');
            const value = String(storage.getItem(key) || '');
            if (!value) continue;
            if (/token|auth|access|bearer|jwt|session/i.test(key)) {
              pushToken(value);
            }
            try {
              const parsed = JSON.parse(value);
              const stack = [parsed];
              while (stack.length) {
                const item = stack.pop();
                if (!item) continue;
                if (typeof item === 'string') {
                  pushToken(item);
                } else if (Array.isArray(item)) {
                  stack.push(...item);
                } else if (typeof item === 'object') {
                  stack.push(...Object.values(item));
                }
              }
            } catch (_err) {}
          }
        } catch (_err) {}
      };
      readStorage(window.localStorage);
      readStorage(window.sessionStorage);
      try {
        const cookieRaw = String(document.cookie || '');
        cookieRaw
          .split(';')
          .map((part) => part.trim())
          .filter(Boolean)
          .forEach((pair) => {
            const idx = pair.indexOf('=');
            const key = idx >= 0 ? pair.slice(0, idx).trim() : pair.trim();
            const value = idx >= 0 ? pair.slice(idx + 1).trim() : '';
            if (!value) return;
            if (/token|auth|access|bearer|jwt|session/i.test(key)) {
              try {
                pushToken(decodeURIComponent(value));
              } catch (_err) {
                pushToken(value);
              }
            }
          });
      } catch (_err) {}
      return Array.from(tokenSet).slice(0, 8);
    };

    const fetchRecordInfoByTaskId = async (taskId, tokenCandidates = []) => {
      const safeTaskId = toText(taskId);
      if (!safeTaskId) return null;
      const encodedTaskId = encodeURIComponent(safeTaskId);
      const endpoints = [
        'https://api.kie.ai/api/v1/jobs/recordInfo?taskId=' + encodedTaskId,
        'https://kie.ai/api/v1/jobs/recordInfo?taskId=' + encodedTaskId,
        '/api/v1/jobs/recordInfo?taskId=' + encodedTaskId
      ];
      const headersList = [{}];
      tokenCandidates.forEach((token) => {
        const clean = toText(token);
        if (!clean) return;
        headersList.push({ Authorization: 'Bearer ' + clean });
      });

      for (const endpoint of endpoints) {
        for (const headers of headersList) {
          try {
            const response = await fetch(endpoint, {
              method: 'GET',
              credentials: 'include',
              mode: 'cors',
              cache: 'no-store',
              headers
            });
            const data = await response.json().catch(() => null);
            if (!data) continue;
            const validCode = Number(data.code) === 200 || Number(data.code) === 0 || data.success === true;
            if (validCode && data.data) return data.data;
            if (data.taskId || data.resultJson || data.resultUrls || data.output) return data;
          } catch (_err) {}
        }
      }
      return null;
    };

    const enrichRowsFromTaskApi = async (recordMap, limit = 20) => {
      const targets = Array.from(recordMap.entries())
        .filter(([, row]) => {
          const taskId = toText(row?.taskId);
          return !!taskId;
        })
        .slice(0, Math.max(1, Number(limit) || 1));
      if (!targets.length) return;

      const tokenCandidates = collectAuthTokenCandidates();
      const runTarget = async ([key, row]) => {
          const info = await fetchRecordInfoByTaskId(row.taskId, tokenCandidates);
          if (!info) return null;
          const inputUrlSet = new Set(
            collectUrlsFromAny(
              info.param,
              info.params,
              info.paramJson,
              info.param_json,
              info.input,
              info.inputs,
              info.source,
              info.sourceImage,
              info.sourceImages,
              info.reference,
              info.referenceImage,
              info.referenceImages
            ).map((url) => toText(url))
          );
          const keepOutputUrls = (urls = []) => {
            const ranked = sortMediaUrls(Array.isArray(urls) ? urls : []);
            const filtered = ranked.filter((url) => {
              const normalized = toText(url);
              if (!normalized) return false;
              if (inputUrlSet.has(normalized)) return false;
              return !isInputLikeUrl(normalized);
            });
            return filtered.length ? filtered : ranked;
          };
          const resultUrls = keepOutputUrls(collectUrlsFromAny(
            info.resultJson,
            info.result,
            info.resultUrls,
            info.result_urls,
            info.output
          ));
          const extraUrls = keepOutputUrls(collectUrlsFromAny(
            info.urls,
            info.mediaUrls,
            info.media_urls,
            info.resultJson,
            info.resultUrls
          ));
          return {
            key,
            state: toText(info.state).toLowerCase() || 'unknown',
            model: toText(info.model),
            createTime: Number(info.createTime || 0),
            updateTime: Number(info.updateTime || 0),
            completeTime: Number(info.completeTime || 0),
            failMsg: toText(info.failMsg),
            failCode: toText(info.failCode),
            prompt: toText((() => {
              try {
                const parsed = typeof info.param === 'string' ? JSON.parse(info.param || '{}') : info.param || {};
                return parsed?.input?.prompt || parsed?.prompt || '';
              } catch (_err) {
                return '';
              }
            })()),
            resultUrls,
            urls: resultUrls.length ? resultUrls : extraUrls
          };
      };
      const settled = [];
      const concurrency = Math.max(2, Math.min(12, Number(limit) > 120 ? 12 : 8));
      for (let i = 0; i < targets.length; i += concurrency) {
        const chunk = targets.slice(i, i + concurrency);
        const chunkSettled = await Promise.allSettled(chunk.map((entry) => runTarget(entry)));
        settled.push(...chunkSettled);
      }

      settled.forEach((entry) => {
        if (entry.status !== 'fulfilled' || !entry.value?.key) return;
        const patch = entry.value;
        const record = recordMap.get(patch.key);
        if (!record) return;
        const mergedResult = sortMediaUrls([...(record.resultUrls || []), ...(patch.resultUrls || [])]);
        const mergedUrls = sortMediaUrls([...(record.urls || []), ...(patch.urls || []), ...mergedResult]);
        record.state = patch.state || record.state || 'unknown';
        record.model = patch.model || record.model || '';
        if (Number(patch.createTime || 0) > 0) {
          record.createTime = Number(patch.createTime || 0);
        } else {
          record.createTime = Number(record.createTime || 0);
        }
        record.updateTime = Math.max(Number(record.updateTime || 0), Number(patch.updateTime || 0));
        record.completeTime = Math.max(Number(record.completeTime || 0), Number(patch.completeTime || 0));
        record.failMsg = patch.failMsg || record.failMsg || '';
        record.failCode = patch.failCode || record.failCode || '';
        record.prompt = patch.prompt || record.prompt || '';
        record.resultUrls = mergedResult;
        record.urls = mergedResult.length ? mergedResult : mergedUrls;
        recordMap.set(patch.key, record);
      });
    };

    const getRowCandidates = () => {
      const set = new Set();
      const selectors = [
        'table tbody tr',
        '[role="row"]',
        '[data-slot="tbody"] tr',
        'tbody tr',
        '[data-row-key]',
        '[data-key]',
        '[class*="table-row"]',
        '[class*="TableRow"]'
      ];
      selectors.forEach((selector) => {
        try {
          document.querySelectorAll(selector).forEach((el) => set.add(el));
        } catch (_err) {}
      });
      const raw = Array.from(set).filter((el) => {
        const text = toText(el.innerText || el.textContent || '');
        if (!text || text.length < 18) return false;
        if (/^no\\s+logs?\\b/i.test(text) || /^no\\s+records?\\b/i.test(text)) return false;
        const hasDate = /\\d{4}[\\/\\-]\\d{1,2}[\\/\\-]\\d{1,2}/.test(text);
        const hasState = /(success|processing|waiting|queue|fail|failed|running)/i.test(text);
        const hasTaskHint = /task\\s*id/i.test(text);
        if (!hasDate && !hasState && !hasTaskHint) return false;
        return true;
      });
      const topLevelRaw = raw.filter((el) => !raw.some((other) => other !== el && el.contains(other)));
      const visibleRows = topLevelRaw.filter((el) => isElementVisible(el) || isElementVisible(el.parentElement));
      if (visibleRows.length) return visibleRows;
      return topLevelRaw;
    };

    const isElementVisible = (el) => {
      if (!el || typeof el.getBoundingClientRect !== 'function') return false;
      const rect = el.getBoundingClientRect();
      if (!rect || rect.width < 2 || rect.height < 2) return false;
      if (rect.bottom < 0 || rect.right < 0) return false;
      const style = getComputedStyle(el);
      if (!style) return false;
      if (style.display === 'none' || style.visibility === 'hidden' || Number(style.opacity || 1) === 0) return false;
      return true;
    };

    const collectVisibleDocumentMediaUrls = () => {
      const out = [];
      const seen = new Set();
      const push = (raw) => {
        const text = toText(raw);
        if (!text || !isMediaLikeUrl(text)) return;
        if (/(favicon|logo|icon|avatar|clarity|cookieyes|googletagmanager)/i.test(text)) return;
        if (seen.has(text)) return;
        seen.add(text);
        out.push(text);
      };

      try {
        document.querySelectorAll('img,video,source,a[href],[data-src],[data-original],[data-url],[poster]').forEach((el) => {
          const visible = isElementVisible(el) || isElementVisible(el.parentElement);
          if (!visible) return;
          push(el.getAttribute && el.getAttribute('src'));
          push(el.getAttribute && el.getAttribute('href'));
          push(el.getAttribute && el.getAttribute('poster'));
          push(el.getAttribute && el.getAttribute('data-src'));
          push(el.getAttribute && el.getAttribute('data-original'));
          push(el.getAttribute && el.getAttribute('data-url'));
          push(el.currentSrc || '');
        });
      } catch (_err) {}

      try {
        const overlays = document.querySelectorAll(
          '[role="tooltip"],[role="dialog"],[data-slot="content"],[class*="popover"],[class*="tooltip"]'
        );
        overlays.forEach((el) => {
          if (!isElementVisible(el)) return;
          extractUrlsFromText(el.innerText || el.textContent || '').forEach((url) => push(url));
          extractUrlsFromElement(el).forEach((url) => push(url));
        });
      } catch (_err) {}

      return sortMediaUrls(out);
    };

    const resolveRowRecordKey = (row, recordMap) => {
      const text = toText(row?.innerText || row?.textContent || '');
      if (!text) return '';
      const taskId = extractTaskId(text, row);
      if (taskId) {
        if (recordMap.has(taskId)) return taskId;
        for (const [key, rowData] of recordMap.entries()) {
          if (String(rowData?.taskId || '').trim() === taskId) return key;
        }
      }
      const candidateKeys = [
        toText(row.getAttribute ? row.getAttribute('data-key') : ''),
        toText(row.getAttribute ? row.getAttribute('data-id') : ''),
        hashText(text + '|'),
        hashText(text)
      ].filter(Boolean);
      for (const key of candidateKeys) {
        if (recordMap.has(key)) return key;
      }
      return '';
    };

    const enrichRowsFromResultButtons = async (rows, recordMap, limit = 10, timeBudgetMs = 3200) => {
      const startedAt = Date.now();
      const targets = [];
      for (const row of rows) {
        if (Date.now() - startedAt > Math.max(600, Number(timeBudgetMs) || 3200)) break;
        const key = resolveRowRecordKey(row, recordMap);
        if (!key) continue;
        const data = recordMap.get(key);
        if (!data) continue;
        const currentResults = Array.isArray(data.resultUrls) ? data.resultUrls : [];
        if (currentResults.length) continue;
        targets.push({ row, key, data });
        if (targets.length >= limit) break;
      }
      for (const target of targets) {
        if (Date.now() - startedAt > Math.max(600, Number(timeBudgetMs) || 3200)) break;
        const { row, key } = target;
        const record = recordMap.get(key);
        if (!record) continue;
        const baseRowUrls = new Set(
          sortMediaUrls([
            ...extractUrlsFromElement(row),
            ...(Array.isArray(record.urls) ? record.urls : [])
          ])
        );
        const controls = [];
        try {
          row.querySelectorAll('button,[role="button"],a,span,div').forEach((node) => {
            const label = toText(
              (node.getAttribute && (node.getAttribute('aria-label') || node.getAttribute('title'))) ||
                node.innerText ||
                node.textContent ||
                ''
            ).toLowerCase();
            if (!label || !/result/.test(label)) return;
            if (!controls.includes(node)) controls.push(node);
          });
        } catch (_err) {}
        if (!controls.length) {
          const rowRect = row.getBoundingClientRect ? row.getBoundingClientRect() : null;
          const fallback = [];
          try {
            row.querySelectorAll('button,[role="button"],a').forEach((node) => {
              const rect = node.getBoundingClientRect ? node.getBoundingClientRect() : null;
              if (!rect || rect.width < 6 || rect.height < 6) return;
              if (rowRect && rect.left < rowRect.left + rowRect.width * 0.45) return;
              fallback.push(node);
            });
          } catch (_err) {}
          fallback
            .sort((a, b) => {
              const ar = a.getBoundingClientRect ? a.getBoundingClientRect() : { left: 0 };
              const br = b.getBoundingClientRect ? b.getBoundingClientRect() : { left: 0 };
              return Number(br.left || 0) - Number(ar.left || 0);
            })
            .forEach((node) => {
              if (!controls.includes(node)) controls.push(node);
            });
        }
        for (const ctrl of controls.slice(0, 2)) {
          if (Date.now() - startedAt > Math.max(600, Number(timeBudgetMs) || 3200)) break;
          const before = new Set(collectVisibleDocumentMediaUrls());
          const beforeCaptured = networkMediaCapture.snapshot();
          try {
            if (typeof ctrl.scrollIntoView === 'function') {
              ctrl.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
            }
            if (typeof ctrl.focus === 'function') ctrl.focus({ preventScroll: true });
          } catch (_err) {}
          try {
            ctrl.dispatchEvent(new MouseEvent('pointerdown', { bubbles: true, cancelable: true }));
            ctrl.dispatchEvent(new MouseEvent('pointerup', { bubbles: true, cancelable: true }));
            ctrl.dispatchEvent(new MouseEvent('mouseenter', { bubbles: true, cancelable: true }));
            ctrl.dispatchEvent(new MouseEvent('mouseover', { bubbles: true, cancelable: true }));
            ctrl.dispatchEvent(new MouseEvent('mousemove', { bubbles: true, cancelable: true }));
            ctrl.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));
            if (typeof ctrl.click === 'function') ctrl.click();
          } catch (_err) {}
          await sleep(240);
          const overlays = [];
          try {
            document
              .querySelectorAll('[role="tooltip"],[role="dialog"],[data-slot="content"],[class*="popover"],[class*="tooltip"]')
              .forEach((node) => {
                if (isElementVisible(node) && !overlays.includes(node)) overlays.push(node);
              });
          } catch (_err) {}
          let scopedUrls = [];
          overlays.forEach((node) => {
            scopedUrls = scopedUrls.concat(extractUrlsFromElement(node));
          });
          const after = collectVisibleDocumentMediaUrls();
          const diffUrls = after.filter((url) => !before.has(url));
          const taskUrls = networkMediaCapture.byTask(record.taskId);
          const networkDiff = networkMediaCapture.diff(beforeCaptured, record.taskId);
          const docTempfileUrls = collectTempfileUrlsFromDocument();
          const candidates = sortMediaUrls([
            ...taskUrls,
            ...networkDiff,
            ...docTempfileUrls,
            ...scopedUrls,
            ...diffUrls,
            ...after.filter((url) => /(tempfile\\.aiquickdraw|result|output|download|generated)/i.test(url))
          ]);
          const tempfileCandidates = candidates.filter((url) => isTempfileUrl(url));
          const preferred = tempfileCandidates.length
            ? tempfileCandidates
            : candidates.filter((url) => !baseRowUrls.has(url));
          const chosen = preferred.length ? preferred : candidates;
          const mergedResult = new Set(Array.isArray(record.resultUrls) ? record.resultUrls : []);
          chosen.forEach((url) => mergedResult.add(url));
          const sortedResult = sortMediaUrls(Array.from(mergedResult));
          if (sortedResult.length) {
            record.resultUrls = sortedResult;
            record.urls = sortedResult;
          } else {
            record.urls = sortMediaUrls(Array.isArray(record.urls) ? record.urls : []);
          }
          recordMap.set(key, record);
          try {
            document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true, cancelable: true }));
          } catch (_err) {}
          await sleep(40);
          if (Array.isArray(record.resultUrls) && record.resultUrls.some((url) => isTempfileUrl(url))) break;
        }
      }
    };

    const getScrollableContainer = (rows = []) => {
      const allCandidates = [];
      const pushCandidate = (el) => {
        if (!el || allCandidates.includes(el)) return;
        allCandidates.push(el);
      };

      pushCandidate(document.scrollingElement);
      pushCandidate(document.documentElement);
      pushCandidate(document.body);

      try {
        document.querySelectorAll('*').forEach((el) => {
          const style = getComputedStyle(el);
          const overflowY = String(style.overflowY || style.overflow || '').toLowerCase();
          const scrollable = overflowY.includes('auto') || overflowY.includes('scroll');
          if (scrollable && el.scrollHeight > el.clientHeight + 120) {
            pushCandidate(el);
          }
        });
      } catch (_err) {}

      let best = document.scrollingElement || document.documentElement || document.body;
      let bestScore = -1;
      allCandidates.forEach((el) => {
        const containsRows = rows.reduce((count, row) => (el && row && el.contains(row) ? count + 1 : count), 0);
        const heightScore = Math.max(0, Number(el.scrollHeight || 0) - Number(el.clientHeight || 0));
        const score = containsRows * 1000 + heightScore;
        if (score > bestScore) {
          bestScore = score;
          best = el;
        }
      });
      return best;
    };

    const getScrollTop = (el) => {
      if (!el) return 0;
      const isPage = el === document.body || el === document.documentElement || el === document.scrollingElement;
      if (isPage) {
        return Number(window.scrollY || document.documentElement.scrollTop || document.body.scrollTop || 0);
      }
      return Number(el.scrollTop || 0);
    };

    const getScrollMax = (el) => {
      if (!el) return 0;
      const isPage = el === document.body || el === document.documentElement || el === document.scrollingElement;
      if (isPage) {
        const full = Math.max(
          Number(document.body?.scrollHeight || 0),
          Number(document.documentElement?.scrollHeight || 0)
        );
        return Math.max(0, full - Number(window.innerHeight || 0));
      }
      return Math.max(0, Number(el.scrollHeight || 0) - Number(el.clientHeight || 0));
    };

    const setScrollTop = (el, value) => {
      if (!el) return;
      const next = Math.max(0, Number(value || 0));
      const isPage = el === document.body || el === document.documentElement || el === document.scrollingElement;
      if (isPage) {
        window.scrollTo(0, next);
      } else {
        el.scrollTop = next;
      }
    };

    const parsePositiveInt = (value) => {
      const text = toText(value).replace(/,/g, '');
      if (!text) return 0;
      if (!/^\d{1,6}$/.test(text)) return 0;
      const parsed = Number.parseInt(text, 10);
      return Number.isFinite(parsed) && parsed > 0 ? parsed : 0;
    };

    const readPageNumberFromNode = (el) => {
      if (!el) return 0;
      const attrHints = [
        el.getAttribute ? el.getAttribute('data-page') : '',
        el.getAttribute ? el.getAttribute('data-page-number') : '',
        el.getAttribute ? el.getAttribute('aria-label') : '',
        el.getAttribute ? el.getAttribute('title') : '',
        el.textContent || ''
      ];
      for (const hint of attrHints) {
        const text = toText(hint);
        if (!text) continue;
        const direct = parsePositiveInt(text);
        if (direct > 0) return direct;
        const pageMatch = text.match(/(?:page|p)\\s*[:#]?\\s*(\\d{1,6})/i);
        if (pageMatch && pageMatch[1]) {
          const parsed = Number.parseInt(pageMatch[1], 10);
          if (Number.isFinite(parsed) && parsed > 0) return parsed;
        }
      }
      return 0;
    };

    const getPaginationContainers = () => {
      const candidates = new Set();
      const selectors = [
        '[class*="MuiTablePagination-root"]',
        '[class*="MuiPagination-root"]',
        '[class*="pagination"]',
        '[class*="Pagination"]',
        '[aria-label*="pagination" i]',
        'nav[data-slot="base"][role="navigation"][data-total][data-active-page]',
        '[data-slot="base"][data-total][data-active-page]'
      ];
      selectors.forEach((selector) => {
        try {
          document.querySelectorAll(selector).forEach((el) => {
            if (!isElementVisible(el)) return;
            candidates.add(el);
          });
        } catch (_err) {}
      });
      try {
        document.querySelectorAll('div,nav,footer,section').forEach((el) => {
          if (!isElementVisible(el)) return;
          const text = toText(el.innerText || el.textContent || '');
          if (!text || text.length > 500) return;
          if (/(rows\\s*per\\s*page|go\\s*to\\s*\\d*\\s*page|go\\s*to\\s*page|\\u6bcf\\s*\\u9875|\\u8df3\\s*\\u8f6c)/i.test(text)) {
            candidates.add(el);
          }
        });
      } catch (_err) {}

      const scoreContainer = (el) => {
        if (!el) return -999;
        const text = toText(el.innerText || el.textContent || '');
        if (!text) return -999;
        const clickableCount = (() => {
          try {
            return el.querySelectorAll('button,a,[role="button"],li').length;
          } catch (_err) {
            return 0;
          }
        })();
        if (clickableCount < 3) return -999;
        let score = 0;
        if (/(rows\\s*per\\s*page|go\\s*to|\\u6bcf\\s*\\u9875|\\u8df3\\s*\\u8f6c)/i.test(text)) score += 60;
        if (/(next|prev|previous|>|<|»|«|\\u4e0a\\u4e00\\u9875|\\u4e0b\\u4e00\\u9875)/i.test(text)) score += 30;
        const pageNums = (text.match(/\\b\\d{1,4}\\b/g) || []).length;
        score += Math.min(36, pageNums * 3);
        if (/\\d{4}[\\/\\-]\\d{1,2}[\\/\\-]\\d{1,2}/.test(text)) score -= 55;
        if (text.length > 700) score -= 40;
        if (text.length > 420) score -= 16;
        if (el.querySelector?.('tbody tr,[role="row"],table')) score -= 45;
        score += Math.min(18, clickableCount);
        return score;
      };

      const ranked = Array.from(candidates)
        .map((el) => ({ el, score: scoreContainer(el) }))
        .filter((entry) => entry.score > -200)
        .sort((a, b) => b.score - a.score);
      if (!ranked.length) return [];

      const expand = new Set();
      ranked.slice(0, 3).forEach((entry) => {
        const base = entry.el;
        if (!base) return;
        expand.add(base);
        if (base.parentElement) expand.add(base.parentElement);
        if (base.parentElement?.parentElement) expand.add(base.parentElement.parentElement);
        try {
          const localExtra = base.querySelectorAll(
            '[class*="MuiPagination-root"],[class*="MuiTablePagination-actions"],[class*="pagination"],nav,ul'
          );
          localExtra.forEach((el) => expand.add(el));
        } catch (_err) {}
        try {
          const parentExtra = base.parentElement?.querySelectorAll?.(
            '[class*="MuiPagination-root"],[class*="MuiTablePagination-actions"],[class*="pagination"],nav,ul'
          );
          parentExtra?.forEach((el) => expand.add(el));
        } catch (_err) {}
      });

      return Array.from(expand).filter((el) => isElementVisible(el));
    };

    const getPaginationGoToInput = (containers = []) => {
      const scorePaginationInput = (input, container = null) => {
        if (!input || !isElementVisible(input)) return -1;
        const attrText = toText(
          String(input.getAttribute?.('aria-label') || '') +
            ' ' +
            String(input.getAttribute?.('placeholder') || '') +
            ' ' +
            String(input.getAttribute?.('name') || '') +
            ' ' +
            String(input.getAttribute?.('title') || '')
        ).toLowerCase();
        const contextText = toText(input.parentElement?.innerText || '').toLowerCase();
        const inputType = String(input.getAttribute?.('type') || input.type || '').toLowerCase();
        const inputSlot = toText(String(input.getAttribute?.('data-slot') || '')).toLowerCase();
        const minValue = parsePositiveInt(input.getAttribute?.('min') || input.min || '');
        const maxValue = parsePositiveInt(input.getAttribute?.('max') || input.max || '');
        const currentValue = parsePositiveInt(input.value || input.getAttribute?.('value') || '');
        const closestNav = input.closest
          ? input.closest('nav,[role="navigation"],[data-slot="base"],[aria-label*="pagination" i]')
          : null;
        const navText = toText(
          String(closestNav?.getAttribute?.('aria-label') || '') +
            ' ' +
            String(closestNav?.getAttribute?.('data-slot') || '') +
            ' ' +
            String(closestNav?.getAttribute?.('role') || '')
        ).toLowerCase();
        const hasPageHint =
          /(go\\s*to|page|\\u9875|\\u8df3\\s*\\u8f6c|pagination|pager)/i.test(attrText) ||
          /(go\\s*to|page|\\u9875|\\u8df3\\s*\\u8f6c|pagination|pager)/i.test(contextText);
        let score = 0;
        if (hasPageHint) score += 80;
        if (inputType === 'number') score += 26;
        if (inputSlot === 'input') score += 40;
        if (minValue >= 1) score += 12;
        if (maxValue >= 2) score += 24;
        if (currentValue >= 1 && maxValue > 0 && currentValue <= maxValue) score += 6;
        if (closestNav) score += 22;
        if (/(pagination|navigation)/i.test(navText)) score += 24;
        if (parsePositiveInt(closestNav?.getAttribute?.('data-total') || '') >= 2) score += 34;
        if (container && container.contains?.(input)) score += 12;
        return score;
      };
      let bestInput = null;
      let bestScore = -1;
      for (const container of containers) {
        let inputs = [];
        try {
          inputs = Array.from(
            container.querySelectorAll(
              'input[type="number"], input[data-slot="input"], input[aria-label*="page" i], input[aria-label*="go" i], input'
            )
          );
        } catch (_err) {
          inputs = [];
        }
        for (const input of inputs) {
          const score = scorePaginationInput(input, container);
          if (score > bestScore) {
            bestScore = score;
            bestInput = input;
          }
        }
      }
      if (bestInput && bestScore >= 46) return bestInput;
      return null;
    };

    const getGlobalPaginationGoToInput = () => {
      try {
        const allInputs = Array.from(
          document.querySelectorAll(
            'input[type="number"], input[data-slot="input"], input[aria-label*="page" i], input[aria-label*="go" i], input'
          )
        );
        let bestInput = null;
        let bestScore = -1;
        for (const input of allInputs) {
          if (!input || !isElementVisible(input)) continue;
          const attrText = toText(
            String(input.getAttribute?.('aria-label') || '') +
              ' ' +
              String(input.getAttribute?.('placeholder') || '') +
              ' ' +
              String(input.getAttribute?.('name') || '') +
              ' ' +
              String(input.getAttribute?.('title') || '') +
              ' ' +
              String(input.getAttribute?.('data-slot') || '')
          ).toLowerCase();
          const contextText = toText(input.parentElement?.innerText || '').toLowerCase();
          const isNumberType = String(input.getAttribute?.('type') || input.type || '').toLowerCase() === 'number';
          const minValue = parsePositiveInt(input.getAttribute?.('min') || input.min || '');
          const maxValue = parsePositiveInt(input.getAttribute?.('max') || input.max || '');
          const closestNav = input.closest
            ? input.closest('nav,[role="navigation"],[data-slot="base"],[aria-label*="pagination" i]')
            : null;
          let score = 0;
          if (/(go\\s*to|page|\\u9875|\\u8df3\\s*\\u8f6c|pagination|pager)/i.test(attrText)) score += 90;
          if (/(go\\s*to|page|\\u9875|\\u8df3\\s*\\u8f6c|pagination|pager)/i.test(contextText)) score += 55;
          if (isNumberType) score += 24;
          if (String(input.getAttribute?.('data-slot') || '').toLowerCase() === 'input') score += 38;
          if (minValue >= 1) score += 10;
          if (maxValue >= 2) score += 24;
          if (closestNav) score += 20;
          if (parsePositiveInt(closestNav?.getAttribute?.('data-total') || '') >= 2) score += 32;
          if (score > bestScore) {
            bestScore = score;
            bestInput = input;
          }
        }
        if (bestInput && bestScore >= 46) return bestInput;
      } catch (_err) {}
      return null;
    };

    const getPaginationControls = (containers = []) => {
      const controls = [];
      const seen = new Set();
      const isControlDisabled = (target, parent = null) => {
        if (target?.hasAttribute?.('disabled') || parent?.hasAttribute?.('disabled')) return true;
        const ariaDisabled = String(
          target?.getAttribute?.('aria-disabled') || parent?.getAttribute?.('aria-disabled') || ''
        )
          .trim()
          .toLowerCase();
        if (ariaDisabled === 'true' || ariaDisabled === '1') return true;
        const dataDisabled = String(
          target?.getAttribute?.('data-disabled') || parent?.getAttribute?.('data-disabled') || ''
        )
          .trim()
          .toLowerCase();
        if (dataDisabled === 'true' || dataDisabled === '1') return true;
        const classBlob = (
          String(target?.className || '') + ' ' + String(parent?.className || '')
        ).toLowerCase();
        if (/data-\[disabled=true\]/.test(classBlob)) return false;
        if (/(^|\s)(is-disabled|disabled)(\s|$)/.test(classBlob)) return true;
        return false;
      };
      const normalizeKind = (label = '', pageNumber = 0) => {
        const text = String(label || '').toLowerCase();
        if (pageNumber > 0) return 'page';
        if (
          /(^|\\b)(next|>|»|\\u4e0b\\u4e00\\u9875|navigate_next|keyboard_arrow_right|chevron_right|arrow_forward|previousnext)(\\b|$)/i.test(
            text
          )
        ) {
          return 'next';
        }
        if (
          /(^|\\b)(prev|previous|<|«|\\u4e0a\\u4e00\\u9875|navigate_before|keyboard_arrow_left|chevron_left|arrow_back|previousnext)(\\b|$)/i.test(
            text
          )
        ) {
          return 'prev';
        }
        if (/(^|\\b)(first|\\u9996\\u9875)(\\b|$)/i.test(text)) return 'first';
        if (/(^|\\b)(last|\\u5c3e\\u9875)(\\b|$)/i.test(text)) return 'last';
        return 'other';
      };
      containers.forEach((container) => {
        let nodes = [];
        try {
          nodes = Array.from(
            container.querySelectorAll(
              'button,a,[role="button"],li,[aria-label],[title],[data-page],[data-page-number]'
            )
          );
        } catch (_err) {
          nodes = [];
        }
        nodes.forEach((node) => {
          if (!node) return;
          let clickable = node;
          if (!/^(button|a)$/i.test(String(node.tagName || ''))) {
            const nested = node.querySelector ? node.querySelector('button,a,[role="button"]') : null;
            if (nested) clickable = nested;
          }
          if (!clickable || seen.has(clickable)) return;
          if (!isElementVisible(clickable)) return;
          const tagName = String(clickable.tagName || '').toLowerCase();
          const tagIsDirectControl = /^(button|a|li)$/.test(tagName);
          const label = toText(
            (clickable.getAttribute && (clickable.getAttribute('aria-label') || clickable.getAttribute('title'))) ||
              clickable.innerText ||
              clickable.textContent ||
              ''
          );
          const classHints = toText(
            String(clickable.className || '') +
              ' ' +
              String(node.className || '') +
              ' ' +
              String(clickable.getAttribute?.('data-slot') || '') +
              ' ' +
              String(node.getAttribute?.('data-slot') || '')
          ).toLowerCase();
          const paginationHints = toText(label + ' ' + classHints);
          if (
            !tagIsDirectControl &&
            !/(pagination|pager|page|rows\\s*per\\s*page|go\\s*to|navigate|chevron|arrow)/i.test(paginationHints)
          ) {
            return;
          }
          const pageNumber = readPageNumberFromNode(clickable) || readPageNumberFromNode(node);
          const kind = normalizeKind((label + ' ' + classHints).trim(), pageNumber);
          if (kind === 'other' && !pageNumber) return;
          const disabled = isControlDisabled(clickable, node);
          const active =
            clickable.getAttribute?.('aria-current') === 'page' ||
            clickable.getAttribute?.('aria-current') === 'true' ||
            clickable.getAttribute?.('data-active') === 'true' ||
            node.getAttribute?.('aria-current') === 'page' ||
            node.getAttribute?.('aria-current') === 'true' ||
            node.getAttribute?.('data-active') === 'true' ||
            /\\bactive\\b/.test(String(clickable.getAttribute?.('aria-label') || '').toLowerCase()) ||
            /\\bactive\\b/.test(String(node.getAttribute?.('aria-label') || '').toLowerCase()) ||
            /active|current|selected/.test(String(clickable.className || '').toLowerCase()) ||
            /active|current|selected/.test(String(node.className || '').toLowerCase());
          seen.add(clickable);
          controls.push({
            el: clickable,
            pageNumber,
            kind,
            label: label.toLowerCase(),
            slot: toText(
              String(clickable.getAttribute?.('data-slot') || '') + ' ' + String(node.getAttribute?.('data-slot') || '')
            ).toLowerCase(),
            disabled,
            active
          });
        });
      });
      return controls;
    };

    const getCurrentPageFromPagination = (containers = getPaginationContainers()) => {
      const activePageValues = [];
      for (const container of containers) {
        const fromActivePage = parsePositiveInt(container?.getAttribute?.('data-active-page') || '');
        if (fromActivePage > 0) activePageValues.push(fromActivePage);
      }
      if (activePageValues.length) {
        const sorted = activePageValues
          .filter((value) => Number.isFinite(value) && value > 0 && value <= 5000)
          .sort((a, b) => b - a);
        if (sorted.length) return sorted[0];
      }
      const controls = getPaginationControls(containers);
      const activePage = controls.find((control) => control.active && control.pageNumber > 0);
      if (activePage) return activePage.pageNumber;
      const goToInput = getPaginationGoToInput(containers);
      const inputPage = parsePositiveInt(goToInput?.value || goToInput?.getAttribute?.('value') || '');
      if (inputPage > 0) return inputPage;
      const allPages = controls
        .map((control) => Number(control.pageNumber || 0))
        .filter((value) => Number.isFinite(value) && value > 0)
        .sort((a, b) => a - b);
      const plausible = allPages.filter((value) => value > 0 && value <= 5000);
      if (plausible.length) {
        const max = plausible[plausible.length - 1];
        if (max > 1) return max;
        if (plausible.includes(1)) return 1;
        if (plausible.length <= 8) {
          const min = plausible[0];
          if (max - min <= 20) return min;
        }
      }
      return 1;
    };

    const getHasNextPageFromPagination = (containers = getPaginationContainers()) => {
      const controls = getPaginationControls(containers);
      const nextCtrl = controls.find((control) => control.kind === 'next');
      if (nextCtrl) return !nextCtrl.disabled;
      const current = getCurrentPageFromPagination(containers);
      const maxByDataTotal = containers.reduce((acc, container) => {
        const value = parsePositiveInt(container?.getAttribute?.('data-total') || '');
        if (!Number.isFinite(value) || value <= 0 || value > 5000) return acc;
        return Math.max(acc, value);
      }, 0);
      if (maxByDataTotal > 0) {
        return current < maxByDataTotal;
      }
      const goToInput = getPaginationGoToInput(containers) || getGlobalPaginationGoToInput();
      const maxByInput = parsePositiveInt(goToInput?.getAttribute?.('max') || goToInput?.max || '');
      if (maxByInput > 0) {
        return current < maxByInput;
      }
      const maxPage = controls.reduce((acc, control) => {
        const value = Number(control.pageNumber || 0);
        if (!Number.isFinite(value) || value <= 0 || value > 5000) return acc;
        return Math.max(acc, value);
      }, 0);
      return maxPage > current;
    };

    const getTotalPagesFromPagination = (containers = getPaginationContainers()) => {
      const fromDataTotal = containers.reduce((acc, container) => {
        const value = parsePositiveInt(container?.getAttribute?.('data-total') || '');
        if (!Number.isFinite(value) || value <= 0 || value > 5000) return acc;
        return Math.max(acc, value);
      }, 0);
      if (fromDataTotal > 0) return fromDataTotal;
      const goToInput = getPaginationGoToInput(containers) || getGlobalPaginationGoToInput();
      const fromInputMax = parsePositiveInt(goToInput?.getAttribute?.('max') || goToInput?.max || '');
      if (fromInputMax > 0) return fromInputMax;
      const controls = getPaginationControls(containers);
      let total = 0;
      controls.forEach((control) => {
        const value = Number(control.pageNumber || 0);
        if (Number.isFinite(value) && value > 0 && value <= 5000 && value > total) total = value;
      });
      const current = getCurrentPageFromPagination(containers);
      const hasNext = getHasNextPageFromPagination(containers);
      if (hasNext && total <= current) total = current + 1;
      if (!total) total = current;
      return Math.max(1, total);
    };

    const clickLikeUser = (el) => {
      if (!el) return false;
      try {
        if (typeof el.scrollIntoView === 'function') {
          el.scrollIntoView({ block: 'center', inline: 'center', behavior: 'instant' });
        }
      } catch (_err) {}
      try {
        el.dispatchEvent(new MouseEvent('pointerdown', { bubbles: true, cancelable: true }));
        el.dispatchEvent(new MouseEvent('pointerup', { bubbles: true, cancelable: true }));
        el.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));
      } catch (_err) {}
      try {
        if (typeof el.click === 'function') {
          el.click();
          return true;
        }
      } catch (_err) {}
      return true;
    };

    const getRowsSignature = () => {
      const rows = getRowCandidates();
      const head = rows
        .slice(0, 6)
        .map((row) => hashText(toText(row.innerText || row.textContent || '').slice(0, 220)));
      return rows.length + '|' + head.join('|');
    };

    const waitForRowsSettle = async ({ expectedPage = 0, beforeSignature = '', timeoutMs = 8000 } = {}) => {
      const startedAt = Date.now();
      let stableCount = 0;
      let lastSignature = '';
      let pollCount = 0;
      pushDebug('wait:settle-start', {
        expectedPage,
        timeoutMs,
        hasBeforeSignature: !!beforeSignature
      });
      while (Date.now() - startedAt < timeoutMs) {
        pollCount += 1;
        const nowSignature = getRowsSignature();
        const rows = getRowCandidates();
        const currentPage = getCurrentPageFromPagination();
        const changed = !beforeSignature || nowSignature !== beforeSignature;
        const pageMatched = expectedPage <= 0 || currentPage === expectedPage;
        if (pageMatched && changed && rows.length) {
          if (nowSignature === lastSignature) stableCount += 1;
          else stableCount = 0;
          lastSignature = nowSignature;
          if (stableCount >= 2) {
            pushDebug('wait:settle-ready', {
              expectedPage,
              pollCount,
              elapsedMs: Date.now() - startedAt,
              rowCount: rows.length,
              currentPage
            });
            return true;
          }
        }
        if (pollCount === 1 || pollCount % 8 === 0) {
          pushDebug('wait:settle-poll', {
            expectedPage,
            pollCount,
            elapsedMs: Date.now() - startedAt,
            rowCount: rows.length,
            currentPage,
            pageMatched,
            changed,
            stableCount
          });
        }
        await sleep(Math.max(110, Math.min(260, waitMs)));
      }
      const rows = getRowCandidates();
      const lastSignatureNow = getRowsSignature();
      const finalPage = getCurrentPageFromPagination();
      const pageMatched = expectedPage <= 0 || finalPage === expectedPage;
      const signatureChanged = !beforeSignature || lastSignatureNow !== beforeSignature;
      pushDebug('wait:settle-timeout', {
        expectedPage,
        timeoutMs,
        rowCount: rows.length,
        currentPage: finalPage,
        pageMatched,
        signatureChanged
      });
      if (!rows.length) return false;
      if (expectedPage > 1 && !pageMatched && signatureChanged) {
        pushDebug('wait:settle-accept-signature', {
          expectedPage,
          timeoutMs,
          rowCount: rows.length,
          currentPage: finalPage
        });
        return true;
      }
      if (!pageMatched) return false;
      if (beforeSignature && !signatureChanged) return false;
      return true;
    };

    const navigateToPage = async (targetPage = 1, preferredContainers = []) => {
      const desired = Math.max(1, Number(targetPage) || 1);
      const containers = Array.isArray(preferredContainers) && preferredContainers.length
        ? preferredContainers
        : getPaginationContainers();
      pushDebug('navigate:init', { desired, containerCount: containers.length });
      if (!containers.length) {
        pushDebug('navigate:no-pagination', { desired });
        return false;
      }

      const goToInput = getPaginationGoToInput(containers);
      if (goToInput || getGlobalPaginationGoToInput()) {
        const directInput = goToInput || getGlobalPaginationGoToInput();
        const setNativeInputValue = (input, value) => {
          if (!input) return;
          const nextValue = String(value ?? '');
          try {
            const proto = Object.getPrototypeOf(input);
            const desc = proto ? Object.getOwnPropertyDescriptor(proto, 'value') : null;
            if (desc && typeof desc.set === 'function') {
              desc.set.call(input, nextValue);
              return;
            }
          } catch (_err) {}
          try {
            input.value = nextValue;
          } catch (_err) {}
        };
        const beforeSignature = getRowsSignature();
        try {
          directInput.focus?.();
          setNativeInputValue(directInput, desired);
          directInput.dispatchEvent(new Event('input', { bubbles: true }));
          directInput.dispatchEvent(new Event('change', { bubbles: true }));
          directInput.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true, cancelable: true }));
          directInput.dispatchEvent(new KeyboardEvent('keypress', { key: 'Enter', bubbles: true, cancelable: true }));
          directInput.dispatchEvent(new KeyboardEvent('keyup', { key: 'Enter', bubbles: true, cancelable: true }));
          directInput.dispatchEvent(new FocusEvent('blur', { bubbles: true }));
          pushDebug('navigate:goto-submit', { desired });
          const settled = await waitForRowsSettle({ expectedPage: desired, beforeSignature, timeoutMs: 5200 });
          const afterGoToPage = getCurrentPageFromPagination(containers);
          pushDebug('navigate:goto-result', { desired, afterGoToPage, settled });
          if (afterGoToPage === desired) return true;
          if (settled && desired > 1) {
            pushDebug('navigate:goto-accept-settle', { desired, afterGoToPage });
            return true;
          }
        } catch (err) {
          pushDebug('navigate:goto-error', { desired, message: String(err?.message || 'error') });
        }
      }

      let guard = 0;
      while (guard < 12) {
        guard += 1;
        const current = getCurrentPageFromPagination(containers);
        pushDebug('navigate:step', { desired, current, guard });
        if (current === desired) return true;

        const controls = getPaginationControls(containers);
        const exact = controls.find((control) => control.kind === 'page' && control.pageNumber === desired && !control.disabled);
        const beforeSignature = getRowsSignature();
        if (exact?.el) {
          pushDebug('navigate:click-exact', { desired, current, guard });
          clickLikeUser(exact.el);
          await waitForRowsSettle({ expectedPage: desired, beforeSignature, timeoutMs: 4600 });
          if (getCurrentPageFromPagination(containers) === desired) return true;
          pushDebug('navigate:exact-not-settled', { desired, guard });
          continue;
        }

        const direction = desired > current ? 'next' : 'prev';
        const stepControl = controls.find((control) => control.kind === direction && !control.disabled);
        if (!stepControl?.el) {
          const refreshedContainers = getPaginationContainers();
          const refreshedControls = getPaginationControls(refreshedContainers);
          const findGlobalFallbackControl = (wantedKind, wantedPage = 0) => {
            let nodes = [];
            try {
              nodes = Array.from(
                document.querySelectorAll(
                  'button,a,[role="button"],li,[aria-label],[title],[data-page],[data-page-number]'
                )
              );
            } catch (_err) {
              nodes = [];
            }
            const isDisabled = (el) => {
              if (el?.hasAttribute?.('disabled')) return true;
              const ariaDisabled = String(el?.getAttribute?.('aria-disabled') || '')
                .trim()
                .toLowerCase();
              if (ariaDisabled === 'true' || ariaDisabled === '1') return true;
              const dataDisabled = String(el?.getAttribute?.('data-disabled') || '')
                .trim()
                .toLowerCase();
              if (dataDisabled === 'true' || dataDisabled === '1') return true;
              const classBlob = String(el?.className || '').toLowerCase();
              if (/data-\[disabled=true\]/.test(classBlob)) return false;
              if (/(^|\s)(is-disabled|disabled)(\s|$)/.test(classBlob)) return true;
              return false;
            };
            const matchDirection = (text, kind) => {
              const value = String(text || '').toLowerCase();
              if (kind === 'next') {
                return /(^|\\b)(next|>|»|\\u4e0b\\u4e00\\u9875|navigate_next|keyboard_arrow_right|chevron_right|arrow_forward|previousnext)(\\b|$)/i.test(
                  value
                );
              }
              return /(^|\\b)(prev|previous|<|«|\\u4e0a\\u4e00\\u9875|navigate_before|keyboard_arrow_left|chevron_left|arrow_back|previousnext)(\\b|$)/i.test(
                value
              );
            };
            for (const node of nodes) {
              if (!node || !isElementVisible(node) || isDisabled(node)) continue;
              const pageNumber = readPageNumberFromNode(node);
              if (wantedKind === 'page' && pageNumber === wantedPage) return node;
              const label = toText(
                String(node.getAttribute?.('aria-label') || '') +
                  ' ' +
                  String(node.getAttribute?.('title') || '') +
                  ' ' +
                  String(node.innerText || node.textContent || '') +
                  ' ' +
                  String(node.className || '')
              );
              if (wantedKind !== 'page' && matchDirection(label, wantedKind)) return node;
            }
            return null;
          };
          const refreshedStep = refreshedControls.find((control) => control.kind === direction && !control.disabled);
          if (refreshedStep?.el) {
            pushDebug('navigate:click-step-refreshed', { desired, current, direction, guard });
            clickLikeUser(refreshedStep.el);
            const expectedStepPage = Math.max(1, current + (direction === 'next' ? 1 : -1));
            await waitForRowsSettle({ expectedPage: expectedStepPage, beforeSignature, timeoutMs: 4200 });
            continue;
          }
          const globalExact = findGlobalFallbackControl('page', desired);
          if (globalExact) {
            pushDebug('navigate:click-global-exact', { desired, current, guard });
            clickLikeUser(globalExact);
            await waitForRowsSettle({ expectedPage: desired, beforeSignature, timeoutMs: 4600 });
            if (getCurrentPageFromPagination(getPaginationContainers()) === desired) return true;
          }
          const globalStep = findGlobalFallbackControl(direction);
          if (globalStep) {
            pushDebug('navigate:click-global-step', { desired, current, direction, guard });
            clickLikeUser(globalStep);
            const expectedStepPage = Math.max(1, current + (direction === 'next' ? 1 : -1));
            await waitForRowsSettle({ expectedPage: expectedStepPage, beforeSignature, timeoutMs: 4200 });
            continue;
          }
          const controlSample = controls.slice(0, 12).map((control) => ({
            kind: control.kind,
            pageNumber: Number(control.pageNumber || 0),
            slot: String(control.slot || ''),
            disabled: !!control.disabled,
            active: !!control.active,
            label: String(control.label || '').slice(0, 48)
          }));
          const refreshedSample = refreshedControls.slice(0, 12).map((control) => ({
            kind: control.kind,
            pageNumber: Number(control.pageNumber || 0),
            slot: String(control.slot || ''),
            disabled: !!control.disabled,
            active: !!control.active,
            label: String(control.label || '').slice(0, 48)
          }));
          pushDebug('navigate:no-step-control', { desired, current, direction, guard });
          pushDebug('navigate:no-step-sample', {
            desired,
            current,
            direction,
            guard,
            controls: controlSample,
            refreshed: refreshedSample
          });
          break;
        }
        pushDebug('navigate:click-step', { desired, current, direction, guard });
        clickLikeUser(stepControl.el);
        const expectedStepPage = Math.max(1, current + (direction === 'next' ? 1 : -1));
        const settled = await waitForRowsSettle({ expectedPage: expectedStepPage, beforeSignature, timeoutMs: 4200 });
        if (settled && expectedStepPage === desired) {
          const pageAfterStep = getCurrentPageFromPagination(getPaginationContainers());
          pushDebug('navigate:step-result', {
            desired,
            current,
            expectedStepPage,
            pageAfterStep,
            guard
          });
          if (pageAfterStep === desired || desired > 1) return true;
        }
      }
      const reached = getCurrentPageFromPagination(containers) === desired;
      pushDebug('navigate:done', { desired, reached, guard });
      return reached;
    };

    const looksLoggedOut = () => {
      const text = String(document.body?.innerText || '').slice(0, 12000).toLowerCase();
      const hasLoginText = /sign\\s*in|log\\s*in|continue\\s*with\\s*google|get\\s*started/.test(text);
      const hasLogsText = /task\\s*id|recent\\s*history|logs/.test(text);
      return hasLoginText && !hasLogsText;
    };

    const harvest = (recordMap) => {
      const rows = getRowCandidates();
      rows.forEach((row, index) => {
        const text = toText(row.innerText || row.textContent || '');
        if (!text) return;
        if (/^time\\s+type\\s+param\\s+status/i.test(text.toLowerCase())) return;
        const taskId = extractTaskId(text, row);
        const urls = extractUrlsFromElement(row);
        if (!taskId && !urls.length && !/\\d{4}[\\/\\-]\\d{1,2}[\\/\\-]\\d{1,2}/.test(text)) return;
        const prompt = extractPrompt(row, text);
        const state = extractStatus(text);
        const stamp = extractTimeMs(text);
        const rawKey =
          taskId || row.getAttribute('data-key') || row.getAttribute('data-id') || hashText(text + '|' + urls.join('|'));
        if (!rawKey) return;
        const signature = hashText(
          String(taskId || '') +
            '|' +
            String(text || '').slice(0, 240) +
            '|' +
            String(stamp || 0) +
            '|' +
            String(urls.slice(0, 4).join('|') || '')
        );
        let key = String(rawKey);
        if (recordMap.has(key)) {
          const existing = recordMap.get(key);
          const existingSig = String(existing?._sig || '');
          if (existingSig && existingSig !== signature) {
            key = String(key) + '-' + String(index) + '-' + String(signature).slice(0, 8);
          }
        }

        const prev = recordMap.get(key);
        const next = prev
          ? { ...prev }
          : {
              id: String(key),
              taskId: taskId || '',
              state: state || 'unknown',
              model: '',
              createTime: stamp || 0,
              updateTime: stamp || 0,
              completeTime: 0,
              failMsg: '',
              failCode: '',
              prompt: '',
              urls: [],
              resultUrls: [],
              _order: Number(recordMap.size || index || 0),
              _sig: signature
            };

        if (taskId && !next.taskId) next.taskId = taskId;
        if (state && next.state === 'unknown') next.state = state;
        if (stamp > 0) {
          next.updateTime = Math.max(Number(next.updateTime || 0), stamp);
          next.createTime = Number(next.createTime || 0) || stamp;
        }
        if (prompt && (!next.prompt || prompt.length > next.prompt.length)) {
          next.prompt = prompt;
        }
        const merged = new Set([...(Array.isArray(next.urls) ? next.urls : []), ...urls]);
        next.urls = sortMediaUrls(Array.from(merged));
        next._sig = signature;
        recordMap.set(key, next);
      });
      return rows;
    };

    return (async () => {
      try {
        if (looksLoggedOut()) {
          pushDebug('auth:logged-out');
          return {
            ok: false,
            authError: true,
            error: 'Not signed in to kie.ai logs yet. Sign in first.',
            debug
          };
        }

        const records = new Map();
        const paginationContainers = getPaginationContainers();
        const hasPagination = paginationContainers.length > 0;
        pushDebug('pagination:detected', { hasPagination, containerCount: paginationContainers.length });

        if (hasPagination) {
          const desiredPage = Math.max(1, Number(pageNum) || 1);
          const currentPage = getCurrentPageFromPagination(paginationContainers);
          pushDebug('pagination:state', { desiredPage, currentPage });
          if (desiredPage > 1 && currentPage !== desiredPage) {
            const moved = await navigateToPage(desiredPage, paginationContainers);
            if (!moved) {
              pushDebug('pagination:navigate-failed', {
                desiredPage,
                currentPage: getCurrentPageFromPagination(paginationContainers)
              });
              return {
                ok: false,
                error: 'Could not open the requested logs page.',
                debug
              };
            }
          } else if (desiredPage === 1 && currentPage !== 1) {
            pushDebug('pagination:page1-no-nav', { desiredPage, currentPage });
          } else {
            await waitForRowsSettle({ expectedPage: desiredPage, beforeSignature: '', timeoutMs: 7000 });
          }

          let stable = 0;
          let lastSignature = '';
          const harvestMaxSteps = fastRowsOnly
            ? Math.max(6, Math.min(14, maxScrollSteps))
            : Math.max(8, Math.min(26, maxScrollSteps));
          pushDebug('pagination:harvest-start', {
            desiredPage,
            maxSteps: harvestMaxSteps
          });
          for (let step = 0; step < harvestMaxSteps; step += 1) {
            harvest(records);
            const signature = getRowsSignature();
            if (signature && signature === lastSignature && records.size > 0) {
              stable += 1;
            } else {
              stable = 0;
            }
            lastSignature = signature;
          if (step === 0 || step % 6 === 0) {
            pushDebug('pagination:harvest-poll', {
              desiredPage,
              step,
              stable,
              recordCount: records.size,
              rowCount: getRowCandidates().length,
              currentPage: getCurrentPageFromPagination()
            });
          }
            if (stable >= 2) {
              pushDebug('pagination:harvest-ready', {
                desiredPage,
                step,
                stable,
                recordCount: records.size
              });
              break;
            }
            await sleep(Math.max(110, Math.min(240, waitMs)));
          }

          harvest(records);
          const finalRows = getRowCandidates();
          const taskHydrateLimit = Math.min(120, Math.max(24, Number(pageSize) * 3));
          const desiredPageBudget = Math.max(1, Number(desiredPage || 1));
          const resultButtonLimit = desiredPageBudget > 1 ? 3 : 6;
          const resultButtonBudgetMs = desiredPageBudget > 1 ? 1600 : 3000;
          const activePageBeforeEnrich = getCurrentPageFromPagination(paginationContainers);
          pushDebug('pagination:rows-collected', {
            rowCount: finalRows.length,
            recordCount: records.size,
            taskHydrateLimit,
            resultButtonLimit,
            resultButtonBudgetMs,
            desiredPage,
            activePageBeforeEnrich
          });
          if (!fastRowsOnly) {
            await enrichRowsFromTaskApi(records, taskHydrateLimit);
            const missingBeforeButtons = Array.from(records.values()).filter((row) => {
              const current = Array.isArray(row?.resultUrls) ? row.resultUrls : [];
              return current.length === 0;
            }).length;
            if (missingBeforeButtons > 0) {
              await enrichRowsFromResultButtons(finalRows, records, resultButtonLimit, resultButtonBudgetMs);
            } else {
              pushDebug('pagination:result-buttons-skip', { reason: 'all-rows-have-result-urls' });
            }
          } else {
            pushDebug('pagination:enrich-skipped', {
              fastRowsOnly: true,
              reason: 'renderer-will-hydrate-task-ids'
            });
          }
          const ordered = Array.from(records.values())
            .sort((a, b) => {
              const aStamp = Number(a.updateTime || a.createTime || 0);
              const bStamp = Number(b.updateTime || b.createTime || 0);
              if (bStamp !== aStamp) return bStamp - aStamp;
              return Number(a._order || 0) - Number(b._order || 0);
            })
            .map((row) => {
              const out = { ...row };
              const prioritizedResultUrls = sortMediaUrls(Array.isArray(out.resultUrls) ? out.resultUrls : []);
              const prioritizedUrls = sortMediaUrls(Array.isArray(out.urls) ? out.urls : []);
              out.resultUrls = prioritizedResultUrls;
              out.urls = prioritizedResultUrls.length ? prioritizedResultUrls : prioritizedUrls;
              delete out._order;
              delete out._sig;
              return out;
            });

          const activePage = getCurrentPageFromPagination(paginationContainers);
          const hasMore = getHasNextPageFromPagination(paginationContainers);
          const pages = Math.max(1, getTotalPagesFromPagination(paginationContainers), activePage, desiredPage);
          const safeRows = ordered.slice(0, Math.max(1, Number(pageSize) || 10));
          const safePageSize = Math.max(1, Number(pageSize) || 10);
          const total = hasMore
            ? Math.max((activePage + 1) * safePageSize, pages * safePageSize)
            : Math.max(0, (activePage - 1) * safePageSize) + safeRows.length;
          pushDebug('pagination:done', {
            activePage,
            pages,
            rows: safeRows.length,
            hasMore
          });

          return {
            ok: true,
            mode: 'scrape',
            data: {
              records: safeRows,
              total,
              pages,
              hasMore,
              debug
            }
          };
        }
        pushDebug('fallback:scroll-mode');

      let lastCount = 0;
      let staleSteps = 0;
      let rows = harvest(records);
      let scrollContainer = getScrollableContainer(rows);

      for (let step = 0; step < maxScrollSteps; step += 1) {
        rows = harvest(records);
        if (records.size > lastCount) {
          staleSteps = 0;
          lastCount = records.size;
        } else {
          staleSteps += 1;
        }

        if (records.size >= targetCount && staleSteps >= 3) break;
        const nearTarget = records.size >= Math.max(pageSize, Math.floor(targetCount * 0.7));
        if (staleSteps >= 14 && nearTarget) break;
        if (staleSteps >= 24) break;

        scrollContainer = getScrollableContainer(rows);
        const primary = scrollContainer;
        const secondary = [document.scrollingElement, document.documentElement, document.body].filter(
          (el) => el && el !== primary
        );
        const containers = [primary, ...secondary].filter(Boolean);
        containers.forEach((container, idx) => {
          const currentTop = getScrollTop(container);
          const maxTop = getScrollMax(container);
          if (maxTop <= 0) return;
          const increment = Math.max(
            280,
            Math.floor((container?.clientHeight || window.innerHeight || 700) * (idx === 0 ? 0.9 : 0.55))
          );
          const nextTop = Math.min(maxTop, currentTop + increment);
          setScrollTop(container, nextTop);
        });
        await sleep(waitMs);

        const afterTop = getScrollTop(primary);
        const maxTop = getScrollMax(primary);
        const nearBottom = maxTop - afterTop <= 8;
        if (nearBottom && maxTop > 0) {
          setScrollTop(primary, Math.max(0, afterTop - 120));
          await sleep(80);
          setScrollTop(primary, maxTop);
          await sleep(waitMs + 140);
        }
      }

      harvest(records);
      const finalRows = getRowCandidates();
      const taskHydrateLimit = Math.min(220, Math.max(40, Number(targetCount || 0) + 80));
      if (!fastRowsOnly) {
        await enrichRowsFromTaskApi(records, taskHydrateLimit);
        await enrichRowsFromResultButtons(finalRows, records, 18);
      } else {
        pushDebug('fallback:enrich-skipped', {
          fastRowsOnly: true,
          reason: 'renderer-will-hydrate-task-ids'
        });
      }
      const ordered = Array.from(records.values())
        .sort((a, b) => {
          const aStamp = Number(a.updateTime || a.createTime || 0);
          const bStamp = Number(b.updateTime || b.createTime || 0);
          if (bStamp !== aStamp) return bStamp - aStamp;
          return Number(a._order || 0) - Number(b._order || 0);
        })
        .map((row) => {
          const out = { ...row };
          const prioritizedResultUrls = sortMediaUrls(Array.isArray(out.resultUrls) ? out.resultUrls : []);
          const prioritizedUrls = sortMediaUrls(Array.isArray(out.urls) ? out.urls : []);
          out.resultUrls = prioritizedResultUrls;
          out.urls = prioritizedResultUrls.length ? prioritizedResultUrls : prioritizedUrls;
          delete out._order;
          delete out._sig;
          return out;
        });

      const start = Math.max(0, (pageNum - 1) * pageSize);
      const paged = ordered.slice(start, start + pageSize);
      const total = ordered.length;
      const pages = Math.max(1, Math.ceil(total / pageSize));

        pushDebug('fallback:done', {
          rows: paged.length,
          total,
          pages,
          hasMore: pageNum < pages
        });
        return {
          ok: true,
          mode: 'scrape',
          data: {
            records: paged,
            total,
            pages,
            hasMore: pageNum < pages,
            debug
          }
        };
      } catch (err) {
        const message = String(err?.message || 'Kie logs scrape failed').trim();
        pushDebug('fatal', { message });
        return {
          ok: false,
          error: message || 'Kie logs scrape failed.',
          debug
        };
      }
    })();
  })();`;

  const timeoutMs = Math.max(
    28_000,
    Math.min(72_000, 24_000 + Math.max(1, Number(safePayload.pageNum) || 1) * 8000)
  );
  const liveDebug = [];
  const readLivePageDebugBuffer = async () => {
    try {
      if (!webContents || webContents.isDestroyed()) return [];
      const pageDebug = await webContents.executeJavaScript(
        `(() => {
          const key = '__kieScrapeDebugBuffer';
          const list = Array.isArray(window[key]) ? window[key] : [];
          return list.slice(-320);
        })();`,
        true
      );
      return Array.isArray(pageDebug) ? pageDebug : [];
    } catch (_err) {
      return [];
    }
  };
  const pushLiveDebug = (entry = {}, { level = 'info' } = {}) => {
    const normalized = entry && typeof entry === 'object' ? entry : {};
    liveDebug.push(normalized);
    if (liveDebug.length > 420) liveDebug.shift();
    emitKieLogsScrapeProgress(sender, {
      stage: String(normalized.event || 'scrape-debug'),
      level,
      detail: String(normalized.event || 'scrape-debug'),
      meta: normalized
    });
  };
  const onConsoleMessage = (_event, _level, message) => {
    const text = String(message || '').trim();
    if (!text.startsWith('[KieScrape]')) return;
    const raw = text.slice('[KieScrape]'.length).trim();
    if (!raw) return;
    try {
      const parsed = JSON.parse(raw);
      pushLiveDebug(parsed, { level: 'info' });
    } catch (_err) {
      pushLiveDebug({ event: 'scrape-console', raw }, { level: 'info' });
    }
  };
  if (webContents && !webContents.isDestroyed()) {
    webContents.on('console-message', onConsoleMessage);
  }
  emitKieLogsScrapeProgress(sender, {
    stage: 'query-dispatched',
    level: 'info',
    detail: `Scrape query dispatched for page ${Number(safePayload.pageNum || 1)}.`,
    meta: { ...safePayload, timeoutMs }
  });
  let timeoutHandle = null;
  const timeoutPromise = new Promise((_, reject) => {
    timeoutHandle = setTimeout(() => {
      reject(new Error(`Kie logs query timed out after ${timeoutMs}ms`));
    }, timeoutMs);
  });
  let result = null;
  try {
    result = await Promise.race([webContents.executeJavaScript(script, true), timeoutPromise]);
  } catch (err) {
    const message = String(err?.message || '').trim();
    if (/timed out/i.test(message)) {
      const pageDebug = await readLivePageDebugBuffer();
      const merged = [...liveDebug, ...pageDebug].filter(Boolean);
      const timeoutError = new Error(message || `Kie logs query timed out after ${timeoutMs}ms`);
      timeoutError.kieDebug = merged.slice(-320);
      timeoutError.kieScrapeError = message || 'Kie logs query timed out';
      emitKieLogsScrapeProgress(sender, {
        stage: 'query-timeout',
        level: 'error',
        detail: timeoutError.message,
        meta: {
          timeoutMs,
          pageNum: Number(safePayload.pageNum || 1),
          pageSize: Number(safePayload.pageSize || 10),
          liveDebugCount: merged.length
        }
      });
      throw timeoutError;
    }
    throw err;
  } finally {
    if (timeoutHandle) clearTimeout(timeoutHandle);
    if (webContents && !webContents.isDestroyed()) {
      try {
        webContents.removeListener('console-message', onConsoleMessage);
      } catch (_err) {}
    }
  }
  const durationMs = Date.now() - startedAt;
  const rowCount = Array.isArray(result?.data?.records) ? result.data.records.length : 0;
  const pages = Number(result?.data?.pages || 0);
  const hasMore = !!result?.data?.hasMore;
  console.info('[KieLogs] query:done', {
    durationMs,
    ok: !!result?.ok,
    rowCount,
    pages,
    hasMore
  });
  if (!result?.ok) {
    const resultDebug = Array.isArray(result?.debug)
      ? result.debug
      : Array.isArray(result?.data?.debug)
        ? result.data.debug
        : [];
    const debugTrail = [...liveDebug, ...resultDebug].filter(Boolean);
    const tailDebug = debugTrail.slice(-6).map((entry) => `${entry?.event || 'event'}@${entry?.at || 0}`);
    console.warn('[KieLogs] query:failed', {
      error: String(result?.error || '').trim() || 'unknown',
      tailDebug
    });
    const detail = tailDebug.length ? ` Debug: ${tailDebug.join(' > ')}` : '';
    const error = new Error(
      (String(result?.error || 'Could not scrape kie.ai logs in this session.').trim() || 'Scrape failed') + detail
    );
    error.kieDebug = debugTrail;
    error.kieScrapeError = String(result?.error || '').trim() || 'Scrape failed';
    throw error;
  }
  emitKieLogsScrapeProgress(sender, {
    stage: 'query-complete',
    level: 'info',
    detail: `Scrape query complete for page ${Number(safePayload.pageNum || 1)}.`,
    meta: {
      durationMs,
      rows: rowCount,
      pages,
      hasMore
    }
  });
  return result;
};

const queryKieLogsPageInternal = async (payload = {}, { sourceWindow = null, sender = null } = {}) => {
  const normalized = normalizeKieLogsQueryPayload(payload);
  console.info('[KieLogs] internal:start', {
    normalized,
    hasSourceWindow: !!sourceWindow
  });
  const targetWindow =
    sourceWindow && !sourceWindow.isDestroyed() ? sourceWindow : await ensureKieLogsBridgeWindow();
  if (!targetWindow || targetWindow.isDestroyed()) {
    throw new Error('Kie logs session window is unavailable.');
  }
  const attemptQuery = () => runKieLogsQueryInWebContents(targetWindow.webContents, normalized, { sender });

  try {
    const result = await attemptQuery();
    console.info('[KieLogs] internal:success', {
      rows: Array.isArray(result?.data?.records) ? result.data.records.length : 0,
      pages: Number(result?.data?.pages || 0),
      hasMore: !!result?.data?.hasMore
    });
    return result;
  } catch (firstErr) {
    console.warn('[KieLogs] internal:first-attempt-failed', String(firstErr?.message || 'Unknown error'));
    if (sourceWindow && !sourceWindow.isDestroyed()) {
      throw firstErr;
    }
    try {
      await ensureKieLogsWindowLoaded(targetWindow, { timeoutMs: 45_000 });
      const retryResult = await attemptQuery();
      console.info('[KieLogs] internal:retry-success', {
        rows: Array.isArray(retryResult?.data?.records) ? retryResult.data.records.length : 0,
        pages: Number(retryResult?.data?.pages || 0),
        hasMore: !!retryResult?.data?.hasMore
      });
      return retryResult;
    } catch (_reloadErr) {
      console.error('[KieLogs] internal:retry-failed', String(firstErr?.message || 'Unknown error'));
      throw firstErr;
    }
  }
};

ipcMain.handle('query-kie-logs-page', async (_event, payload = {}) => {
  try {
    console.info('[KieLogs] ipc:query', payload);
    emitKieLogsScrapeProgress(_event?.sender, {
      stage: 'query-start',
      level: 'info',
      detail: `Starting scrape request for page ${Math.max(1, Number(payload?.pageNum) || 1)}.`,
      meta: payload && typeof payload === 'object' ? payload : undefined
    });
    const result = await queryKieLogsPageInternal(payload, { sender: _event?.sender });
    return {
      success: true,
      mode: String(result?.mode || 'scrape'),
      data: result?.data || {}
    };
  } catch (err) {
    console.error('[KieLogs] ipc:query-failed', err?.stack || err?.message || err);
    const debug = Array.isArray(err?.kieDebug) ? err.kieDebug : [];
    emitKieLogsScrapeProgress(_event?.sender, {
      stage: 'query-failed',
      level: 'error',
      detail: String(err?.message || 'Kie logs scrape query failed.').trim(),
      meta: {
        debugCount: debug.length
      }
    });
    return {
      success: false,
      error: err?.message || 'Could not query kie logs page.',
      data: {
        debug
      }
    };
  }
});

ipcMain.handle('connect-kie-logs-account', async (event) => {
  const startedAt = Date.now();
  const trace = [];
  const report = ({ step = '', status = 'active', detail = '', meta = undefined } = {}) => {
    const entry = {
      at: Date.now(),
      step: String(step || '').trim(),
      status: String(status || 'active').trim().toLowerCase(),
      detail: String(detail || '').trim(),
      elapsedMs: Math.max(0, Date.now() - startedAt),
      meta: meta && typeof meta === 'object' ? meta : undefined
    };
    trace.push(entry);
    emitKieLogsConnectProgress(event?.sender, entry);
  };

  report({
    step: 'connect-start',
    status: 'active',
    detail: 'Starting kie.ai background connection sequence.'
  });
  ensureKieLogsAuthCapture();
  try {
    report({
      step: 'auth-capture-bind',
      status: 'done',
      detail: 'Authorization capture is bound to kie session requests.'
    });
    const maxAttempts = 2;
    let lastErr = null;
    for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
      report({
        step: 'connect-attempt',
        status: 'active',
        detail: `Initializing hidden kie logs bridge (attempt ${attempt}/${maxAttempts}).`,
        meta: { attempt, maxAttempts }
      });
      try {
        await ensureKieLogsBridgeWindow({
          onProgress: (entry = {}) => {
            report({
              ...entry,
              meta: {
                ...(entry?.meta && typeof entry.meta === 'object' ? entry.meta : {}),
                attempt
              }
            });
          }
        });
        report({
          step: 'connect-attempt-success',
          status: 'done',
          detail: `Hidden bridge ready on attempt ${attempt}/${maxAttempts}.`,
          meta: { attempt, maxAttempts }
        });
        lastErr = null;
        break;
      } catch (err) {
        lastErr = err;
        const errMsg = String(err?.message || 'Unknown bridge error').trim();
        report({
          step: 'connect-attempt-failed',
          status: 'error',
          detail: `Attempt ${attempt}/${maxAttempts} failed: ${errMsg}`,
          meta: { attempt, maxAttempts }
        });
        if (attempt < maxAttempts) {
          report({
            step: 'connect-retry-reset',
            status: 'active',
            detail: 'Resetting hidden bridge window before retry...'
          });
          disposeKieLogsBridgeWindow({ reason: `connect-retry-${attempt}` });
          await new Promise((resolve) => setTimeout(resolve, 420));
          continue;
        }
      }
    }
    if (lastErr) throw lastErr;
    // Keep connect lightweight. Real validation happens in the first logs query.
    report({
      step: 'connect-ready',
      status: 'done',
      detail: 'Hidden kie logs session is ready for activity queries.'
    });
    return {
      success: true,
      mode: 'session',
      connectedAt: Date.now(),
      background: true,
      durationMs: Math.max(0, Date.now() - startedAt),
      trace
    };
  } catch (err) {
    const message = String(err?.message || '').trim();
    report({
      step: 'connect-failed',
      status: 'error',
      detail: message || 'Could not initialize hidden kie logs window.'
    });
    if (/not signed in|sign in|log in|login|session|expired|unauthori|401|forbidden|token/i.test(message)) {
      return {
        success: false,
        error: 'Background session check failed. Sign in to kie.ai in this app session, then reload activity.',
        durationMs: Math.max(0, Date.now() - startedAt),
        trace
      };
    }
    return {
      success: false,
      error: message || 'Could not connect kie.ai logs account.',
      durationMs: Math.max(0, Date.now() - startedAt),
      trace
    };
  }
});

ipcMain.handle('disconnect-kie-logs-account', async () => {
  try {
    const authSession = session.fromPartition(KIE_LOGS_AUTH_PARTITION);
    await authSession.clearStorageData({
      storages: ['cookies', 'localstorage', 'indexdb', 'serviceworkers', 'websql', 'filesystem', 'shadercache']
    });
    try {
      await authSession.clearAuthCache();
    } catch (_err) {}
    try {
      await authSession.clearCache();
    } catch (_err) {}
    disposeKieLogsBridgeWindow({ reason: 'manual-disconnect' });
    kieLogsLastBearerToken = '';
    return { success: true };
  } catch (err) {
    return {
      success: false,
      error: err?.message || 'Could not disconnect kie logs account.'
    };
  }
});

const getWebContentsById = (id = 0) => {
  const targetId = Number(id || 0);
  if (!Number.isFinite(targetId) || targetId <= 0) return null;
  const win = BrowserWindow.getAllWindows().find((entry) => Number(entry?.webContents?.id || 0) === targetId);
  if (!win || win.isDestroyed() || !win.webContents || win.webContents.isDestroyed()) return null;
  return win.webContents;
};

const emitRunpodRemoteTaskEvent = (task = null, payload = {}) => {
  if (!task || typeof task !== 'object') return;
  const target = getWebContentsById(task.webContentsId);
  if (!target) return;
  try {
    target.send('runpod-remote-task-event', {
      taskId: String(task.id || '').trim(),
      podId: String(task.podId || '').trim(),
      label: String(task.label || '').trim(),
      at: Date.now(),
      ...payload
    });
  } catch (_err) {}
};

ipcMain.handle('runpod-list-pods', async (_event, payload = {}) => {
  const apiKey = sanitizeRunpodApiKey(payload?.apiKey || '');
  if (!apiKey) {
    return { success: false, error: 'RunPod API key is required.', pods: [] };
  }
  const queryAttempts = [RUNPOD_LIST_PODS_QUERY, RUNPOD_LIST_PODS_QUERY_FALLBACK];
  const errors = [];
  for (const query of queryAttempts) {
    try {
      const data = await runpodGraphqlRequest(apiKey, query, {});
      const pods = extractRunpodPods(data);
      return { success: true, pods };
    } catch (err) {
      errors.push(String(err?.message || 'Unknown RunPod error'));
    }
  }
  try {
    const restPayload = await runpodRestRequest(apiKey, '/pods?includeMachine=true&includeNetworkVolume=true');
    const restList = Array.isArray(restPayload) ? restPayload : [];
    const pods = restList.map((entry) => normalizeRunpodPod(entry)).filter(Boolean);
    return { success: true, pods };
  } catch (err) {
    errors.push(String(err?.message || 'RunPod REST fallback failed'));
  }
  return {
    success: false,
    error: errors[0] || 'Could not load RunPod pods.',
    debug: errors,
    pods: []
  };
});

ipcMain.handle('runpod-list-gpu-types', async (_event, payload = {}) => {
  const apiKey = sanitizeRunpodApiKey(payload?.apiKey || '');
  const dataCenterId = String(payload?.dataCenterId || '').trim();
  if (!apiKey) return { success: false, error: 'RunPod API key is required.', gpuTypes: [] };
  try {
    const data = await runpodGraphqlRequest(apiKey, RUNPOD_LIST_GPU_TYPES_QUERY, { dataCenterId: dataCenterId || null });
    const list = Array.isArray(data?.gpuTypes) ? data.gpuTypes : [];
    const gpuTypes = list
      .map((entry) => {
        const id = String(entry?.id || '').trim();
        if (!id) return null;
        const displayName = String(entry?.displayName || '').trim() || id;
        const memoryInGb = Number(entry?.memoryInGb || 0) || 0;
        const secure = entry?.secureLowestPrice && typeof entry.secureLowestPrice === 'object' ? entry.secureLowestPrice : {};
        const community = entry?.communityLowestPrice && typeof entry.communityLowestPrice === 'object' ? entry.communityLowestPrice : {};
        const any = entry?.anyLowestPrice && typeof entry.anyLowestPrice === 'object' ? entry.anyLowestPrice : {};
        const scoped = entry?.scopedLowestPrice && typeof entry.scopedLowestPrice === 'object' ? entry.scopedLowestPrice : {};
        const secureScoped = entry?.secureScopedLowestPrice && typeof entry.secureScopedLowestPrice === 'object' ? entry.secureScopedLowestPrice : {};
        const communityScoped =
          entry?.communityScopedLowestPrice && typeof entry.communityScopedLowestPrice === 'object' ? entry.communityScopedLowestPrice : {};
        const counts = (value = null) => (Array.isArray(value?.availableGpuCounts) ? value.availableGpuCounts.map((n) => Number(n || 0) || 0).filter((n) => n > 0) : []);
        const securePrice = Number(secure?.uninterruptablePrice || 0) || 0;
        const communityPrice = Number(community?.uninterruptablePrice || 0) || 0;
        const anyPrice = Number(any?.uninterruptablePrice || 0) || 0;
        const scopedPrice = Number(scoped?.uninterruptablePrice || 0) || 0;
        const secureScopedPrice = Number(secureScoped?.uninterruptablePrice || 0) || 0;
        const communityScopedPrice = Number(communityScoped?.uninterruptablePrice || 0) || 0;
        return {
          id,
          displayName,
          memoryInGb,
          dataCenterId,
          secureCloud: entry?.secureCloud === true,
          communityCloud: entry?.communityCloud === true,
          securePricePerHr: securePrice > 0 ? securePrice : 0,
          communityPricePerHr: communityPrice > 0 ? communityPrice : 0,
          anyPricePerHr: anyPrice > 0 ? anyPrice : 0,
          scopedPricePerHr: scopedPrice > 0 ? scopedPrice : 0,
          secureScopedPricePerHr: secureScopedPrice > 0 ? secureScopedPrice : 0,
          communityScopedPricePerHr: communityScopedPrice > 0 ? communityScopedPrice : 0,
          secureStockStatus: String(secure?.stockStatus || '').trim(),
          communityStockStatus: String(community?.stockStatus || '').trim(),
          anyStockStatus: String(any?.stockStatus || '').trim(),
          scopedStockStatus: String(scoped?.stockStatus || '').trim(),
          secureScopedStockStatus: String(secureScoped?.stockStatus || '').trim(),
          communityScopedStockStatus: String(communityScoped?.stockStatus || '').trim(),
          secureAvailableGpuCounts: counts(secure),
          communityAvailableGpuCounts: counts(community),
          anyAvailableGpuCounts: counts(any),
          scopedAvailableGpuCounts: counts(scoped),
          secureScopedAvailableGpuCounts: counts(secureScoped),
          communityScopedAvailableGpuCounts: counts(communityScoped)
        };
      })
      .filter(Boolean)
      .sort((a, b) => String(a?.displayName || a?.id || '').localeCompare(String(b?.displayName || b?.id || '')));
    return { success: true, gpuTypes, dataCenterId };
  } catch (err) {
    return {
      success: false,
      error: String(err?.message || 'Could not load RunPod GPU types.').trim() || 'Could not load RunPod GPU types.',
      gpuTypes: []
    };
  }
});

ipcMain.handle('runpod-account-status', async (_event, payload = {}) => {
  const apiKey = sanitizeRunpodApiKey(payload?.apiKey || '');
  if (!apiKey) return { success: false, connected: false, error: 'RunPod API key is required.' };
  try {
    const data = await runpodGraphqlRequest(apiKey, RUNPOD_ACCOUNT_QUERY, {});
    const myself = data?.myself && typeof data.myself === 'object' ? data.myself : {};
    return {
      success: true,
      connected: true,
      accountId: String(myself?.id || '').trim(),
      balance: Number(myself?.clientBalance || 0) || 0
    };
  } catch (err) {
    const raw = String(err?.message || 'RunPod account validation failed.').trim() || 'RunPod account validation failed.';
    const hint401 = /401|unauthori|forbidden|invalid/i.test(raw)
      ? ' Auth failed: ensure this is a RunPod API key (rpa_...), not prefixed with "Bearer ".'
      : '';
    const masked = maskRunpodKey(apiKey);
    return {
      success: false,
      connected: false,
      error: `${raw}${hint401} Key preview: ${masked.preview} (len ${masked.length}).`.trim()
    };
  }
});

ipcMain.handle('runpod-get-pod', async (_event, payload = {}) => {
  const apiKey = sanitizeRunpodApiKey(payload?.apiKey || '');
  const podId = String(payload?.podId || '').trim();
  if (!apiKey) return { success: false, error: 'RunPod API key is required.' };
  if (!podId) return { success: false, error: 'Pod ID is required.' };
  try {
    const data = await runpodGraphqlRequest(apiKey, RUNPOD_GET_POD_QUERY, { podId });
    const pod = normalizeRunpodPod(data?.pod || null);
    if (pod) return { success: true, pod };
  } catch (_err) {}
  try {
    const data = await runpodGraphqlRequest(apiKey, RUNPOD_LIST_PODS_QUERY, {});
    const pods = extractRunpodPods(data);
    const match = pods.find((entry) => String(entry?.id || '').trim() === podId);
    if (match) return { success: true, pod: match };
  } catch (_err) {}
  try {
    const restPod = await runpodRestRequest(apiKey, `/pods/${encodeURIComponent(podId)}?includeMachine=true&includeNetworkVolume=true`);
    const pod = normalizeRunpodPod(restPod);
    if (pod) return { success: true, pod };
    return { success: false, error: `Pod "${podId}" not found in your account.` };
  } catch (err) {
    return { success: false, error: String(err?.message || 'Could not load pod details.').trim() || 'Could not load pod details.' };
  }
});

ipcMain.handle('runpod-create-pod', async (_event, payload = {}) => {
  const apiKey = sanitizeRunpodApiKey(payload?.apiKey || '');
  if (!apiKey) return { success: false, error: 'RunPod API key is required.' };
  const name = String(payload?.name || '').trim() || `content-studio-lora-${Date.now()}`;
  const gpuTypeId = String(payload?.gpuTypeId || '').trim() || 'NVIDIA GeForce RTX 4090';
  const imageName = String(payload?.imageName || '').trim() || 'runpod/pytorch:2.1.0-py3.10-cuda11.8.0-devel-ubuntu22.04';
  const ports = String(payload?.ports || '').trim() || '8675/http,22/tcp';
  const cloudType = String(payload?.cloudType || '').trim().toUpperCase() || 'COMMUNITY';
  const volumeInGb = Math.max(20, Number(payload?.volumeInGb || 80) || 80);
  const containerDiskInGb = Math.max(20, Number(payload?.containerDiskInGb || 40) || 40);
  const minVcpuCount = Math.max(2, Number(payload?.minVcpuCount || 2) || 2);
  const minMemoryInGb = Math.max(8, Number(payload?.minMemoryInGb || 15) || 15);
  const gpuCount = Math.max(1, Number(payload?.gpuCount || 1) || 1);
  const volumeMountPath = String(payload?.volumeMountPath || '').trim() || '/workspace';
  const dockerArgs = String(payload?.dockerArgs || '').trim();
  const env = Array.isArray(payload?.env)
    ? payload.env
        .map((entry) => ({
          key: String(entry?.key || '').trim(),
          value: String(entry?.value || '')
        }))
        .filter((entry) => entry.key)
    : [];
  const input = {
    cloudType,
    gpuCount,
    volumeInGb,
    containerDiskInGb,
    minVcpuCount,
    minMemoryInGb,
    gpuTypeId,
    name,
    imageName,
    dockerArgs,
    ports,
    volumeMountPath,
    env
  };
  try {
    const data = await runpodGraphqlRequest(apiKey, RUNPOD_CREATE_POD_MUTATION, { input });
    const pod = normalizeRunpodPod(data?.podFindAndDeployOnDemand || null);
    if (!pod) return { success: false, error: 'RunPod did not return a pod.' };
    return { success: true, pod };
  } catch (err) {
    return { success: false, error: String(err?.message || 'Could not create pod.').trim() || 'Could not create pod.' };
  }
});

ipcMain.handle('runpod-start-pod', async (_event, payload = {}) => {
  const apiKey = sanitizeRunpodApiKey(payload?.apiKey || '');
  const podId = String(payload?.podId || '').trim();
  if (!apiKey) return { success: false, error: 'RunPod API key is required.' };
  if (!podId) return { success: false, error: 'Pod ID is required.' };
  const gpuCount = Math.max(1, Number(payload?.gpuCount || 1) || 1);
  try {
    const data = await runpodGraphqlRequest(apiKey, RUNPOD_START_POD_MUTATION, { podId, gpuCount });
    const pod = normalizeRunpodPod(data?.podResume || null);
    if (!pod) return { success: false, error: 'RunPod did not return pod status.' };
    return { success: true, pod };
  } catch (err) {
    const message = String(err?.message || 'Could not start pod.').trim() || 'Could not start pod.';
    if (!isRunpodCapacityError(message)) {
      return { success: false, error: message };
    }
    try {
      const migrated = await migrateRunpodPodNatively({
        apiKey,
        sourcePodId: podId,
        timeoutMs: 10 * 60_000
      });
      const migratedPod = normalizeRunpodPod(migrated?.pod || null);
      if (!migratedPod) throw new Error('RunPod did not return a migrated pod.');
      const state = loadRunpodComfyState();
      if (!state.podId || String(state.podId || '').trim() === podId) {
        saveRunpodComfyState({
          podId: String(migratedPod.id || '').trim(),
          proxyUrl: buildComfyProxyUrl(String(migratedPod.id || '').trim(), 8188),
          templateId: String(migratedPod.templateId || '').trim(),
          networkVolumeId: String(migratedPod.networkVolumeId || '').trim(),
          gpuTypeId: String(migratedPod.gpuTypeId || '').trim(),
          dataCenterId: String(migratedPod.dataCenterId || '').trim(),
          podStatus: 'starting',
          statusDetail: `RunPod native migration completed: ${podId} -> ${String(migratedPod.id || '').trim()}.`,
          lastStartedTime: Date.now(),
          lastError: ''
        });
      }
      return {
        success: true,
        pod: migratedPod,
        migrated: true,
        nativeMigration: migrated?.migration || null,
        migratedFromPodId: podId,
        migratedToPodId: String(migratedPod?.id || '').trim()
      };
    } catch (migrateErr) {
      if (shouldUseRestFallbackMigration()) {
        try {
          const migrated = await createMigratedPodFromSource({ apiKey, sourcePodId: podId, comfyPort: 8188 });
          const migratedPod = normalizeRunpodPod(migrated?.pod || null);
          if (!migratedPod) throw new Error('RunPod did not return a migrated pod.');
          const state = loadRunpodComfyState();
          if (!state.podId || String(state.podId || '').trim() === podId) {
            saveRunpodComfyState({
              podId: String(migratedPod.id || '').trim(),
              proxyUrl: buildComfyProxyUrl(String(migratedPod.id || '').trim(), 8188),
              templateId: String(migrated?.config?.templateId || migratedPod.templateId || '').trim(),
              networkVolumeId: String(migrated?.config?.networkVolumeId || migratedPod.networkVolumeId || '').trim(),
              gpuTypeId: String(migrated?.config?.gpuTypeId || migratedPod.gpuTypeId || '').trim(),
              dataCenterId: String(migrated?.config?.dataCenterId || migratedPod.dataCenterId || '').trim(),
              podStatus: 'starting',
              statusDetail: `REST fallback migration completed: ${podId} -> ${String(migratedPod.id || '').trim()}.`,
              lastStartedTime: Date.now(),
              lastError: ''
            });
          }
          return {
            success: true,
            pod: migratedPod,
            migrated: true,
            fallbackMigration: true,
            migratedFromPodId: podId,
            migratedToPodId: String(migratedPod?.id || '').trim()
          };
        } catch (fallbackErr) {
          return {
            success: false,
            error: `${message} RunPod native migration failed: ${String(migrateErr?.message || '').trim()}. REST recreate fallback also failed: ${String(
              fallbackErr?.message || 'unknown error'
            ).trim()}`
          };
        }
      }
      const migrateMessage =
        String(migrateErr?.message || buildRunpodNativeMigrationMessage(message)).trim() ||
        'Automatic migration failed after GPU capacity error.';
      return {
        success: false,
        error: buildRunpodNativeMigrationMessage(`${message} Automatic RunPod migration failed: ${migrateMessage}`)
      };
    }
  }
});

ipcMain.handle('runpod-stop-pod', async (_event, payload = {}) => {
  const apiKey = sanitizeRunpodApiKey(payload?.apiKey || '');
  const podId = String(payload?.podId || '').trim();
  if (!apiKey) return { success: false, error: 'RunPod API key is required.' };
  if (!podId) return { success: false, error: 'Pod ID is required.' };
  try {
    const data = await runpodGraphqlRequest(apiKey, RUNPOD_STOP_POD_MUTATION, { podId });
    const pod = normalizeRunpodPod(data?.podStop || null);
    if (!pod) return { success: false, error: 'RunPod did not return pod status.' };
    return { success: true, pod };
  } catch (err) {
    return { success: false, error: String(err?.message || 'Could not stop pod.').trim() || 'Could not stop pod.' };
  }
});

const getRunpodComfyEnv = (payload = {}) => {
  const incomingApiKey = sanitizeRunpodApiKey(payload?.apiKey || '');
  const persisted = loadRunpodComfyState();
  const sshKeyPath = String(payload?.sshKeyPath || '').trim() || String(process.env.RUNPOD_SSH_KEY_PATH || '').trim() || '~/.ssh/id_ed25519';
  const cleanVramMode = (value = '') => {
    const mode = String(value || '').trim().toLowerCase();
    if (mode === 'high' || mode === 'highvram') return 'high';
    if (mode === 'low' || mode === 'lowvram') return 'low';
    return 'normal';
  };
  const env = {
    apiKey: incomingApiKey || sanitizeRunpodApiKey(process.env.RUNPOD_API_KEY || ''),
    podId: String(process.env.RUNPOD_POD_ID || '').trim(),
    templateId: String(process.env.RUNPOD_TEMPLATE_ID || '').trim(),
    networkVolumeId: String(process.env.RUNPOD_NETWORK_VOLUME_ID || '').trim(),
    gpuTypeId: String(process.env.RUNPOD_GPU_TYPE_ID || '').trim(),
    dataCenterId: String(process.env.RUNPOD_DATA_CENTER_ID || '').trim(),
    comfyPort: Math.max(1, Number(process.env.COMFY_PORT || 8188) || 8188),
    comfyVramMode: cleanVramMode(payload?.comfyVramMode || process.env.COMFY_VRAM_MODE || 'normal'),
    forceRelaunch: !!payload?.forceRelaunch,
    sshKeyPath
  };
  if (!env.podId) env.podId = String(persisted.podId || '').trim();
  if (!env.templateId) env.templateId = String(persisted.templateId || '').trim();
  if (!env.networkVolumeId) env.networkVolumeId = String(persisted.networkVolumeId || '').trim();
  if (!env.gpuTypeId) env.gpuTypeId = String(persisted.gpuTypeId || '').trim();
  if (!env.dataCenterId) env.dataCenterId = String(persisted.dataCenterId || '').trim();
  return env;
};

const findPodSnapshotById = async (apiKey = '', podId = '') => {
  const id = String(podId || '').trim();
  if (!id) return null;
  let graphqlPod = null;
  try {
    const data = await runpodGraphqlRequest(apiKey, RUNPOD_GET_POD_QUERY, { podId: id });
    const pod = normalizeRunpodPod(data?.pod || null);
    if (pod) graphqlPod = pod;
  } catch (_err) {}

  try {
    const restPod = await runpodRestRequest(apiKey, `/pods/${encodeURIComponent(id)}?includeMachine=true&includeNetworkVolume=true`);
    const restNormalized = normalizeRunpodPod(restPod);
    if (restNormalized) return restNormalized;
  } catch (_err) {}

  if (graphqlPod) return graphqlPod;

  try {
    const data = await runpodGraphqlRequest(apiKey, RUNPOD_LIST_PODS_QUERY, {});
    const pods = extractRunpodPods(data);
    const match = pods.find((entry) => String(entry?.id || '').trim() === id) || null;
    if (match) return match;
  } catch (_err) {
    return null;
  }
  return null;
};

const toEpochMs = (value = null) => {
  if (value === null || value === undefined) return 0;
  if (typeof value === 'number' && Number.isFinite(value)) {
    if (value > 1_000_000_000_000) return Math.floor(value);
    if (value > 1_000_000_000) return Math.floor(value * 1000);
    return Math.floor(value);
  }
  const text = String(value || '').trim();
  if (!text) return 0;
  const asNum = Number(text);
  if (Number.isFinite(asNum) && asNum > 0) return toEpochMs(asNum);
  const parsed = Date.parse(text);
  return Number.isFinite(parsed) ? parsed : 0;
};

const pickMostRecentRunpodPod = (list = []) => {
  const pods = Array.isArray(list) ? list : [];
  if (!pods.length) return null;
  const score = (pod = {}) => {
    const candidates = [
      pod?.updatedAt,
      pod?.lastStatusChange,
      pod?.desiredStatusUpdatedAt,
      pod?.createdAt,
      pod?.runtime?.lastStartedAt,
      pod?.runtime?.uptimeInSeconds ? Date.now() - Number(pod.runtime.uptimeInSeconds) * 1000 : 0
    ];
    return Math.max(...candidates.map(toEpochMs), 0);
  };
  return [...pods].sort((a, b) => score(b) - score(a))[0] || pods[0];
};

const getMostRecentPodSnapshot = async (apiKey = '') => {
  try {
    const data = await runpodGraphqlRequest(apiKey, RUNPOD_LIST_PODS_QUERY, {});
    const pods = extractRunpodPods(data);
    const recent = pickMostRecentRunpodPod(pods);
    if (recent) return recent;
  } catch (_err) {}
  try {
    const restPods = await runpodRestRequest(apiKey, '/pods?includeMachine=true&includeNetworkVolume=true');
    const list = Array.isArray(restPods) ? restPods : [];
    const recent = pickMostRecentRunpodPod(list);
    if (!recent) return null;
    return normalizeRunpodPod(recent);
  } catch (_err) {
    return null;
  }
};

const getMostRecentPodFromGraphql = async (apiKey = '') => {
  const data = await runpodGraphqlRequest(apiKey, RUNPOD_LIST_PODS_QUERY, {});
  const pods = extractRunpodPods(data);
  return pickMostRecentRunpodPod(pods);
};

const pickMostRecentRunningRunpodPod = (list = []) => {
  const pods = (Array.isArray(list) ? list : []).filter((pod) => isRunpodPodRunning(pod));
  if (!pods.length) return null;
  return pickMostRecentRunpodPod(pods);
};

const createComfyPod = async (env = {}) => {
  const portsSpec = String(env.ports || '').trim() || buildRunpodPortsSpec({ comfyPort: env.comfyPort, sourcePorts: [] });
  const sourceOverrides = env.sourceSpec && typeof env.sourceSpec === 'object' ? env.sourceSpec : {};
  const input = {
    name: String(sourceOverrides.name || '').trim() || `comfyui-${Date.now()}`,
    cloudType: String(sourceOverrides.cloudType || '').trim().toUpperCase() || 'ALL',
    gpuCount: Math.max(1, Number(sourceOverrides.gpuCount || 1) || 1),
    containerDiskInGb: Math.max(10, Number(sourceOverrides.containerDiskInGb || 40) || 40),
    minVcpuCount: Math.max(1, Number(sourceOverrides.minVcpuCount || 2) || 2),
    minMemoryInGb: Math.max(2, Number(sourceOverrides.minMemoryInGb || 15) || 15),
    volumeMountPath: String(sourceOverrides.volumeMountPath || '').trim() || '/workspace',
    ports: portsSpec,
    templateId: env.templateId,
    networkVolumeId: env.networkVolumeId,
    gpuTypeId: env.gpuTypeId
  };
  if (Number(sourceOverrides.volumeInGb || 0) > 0) input.volumeInGb = Math.max(1, Number(sourceOverrides.volumeInGb || 0) || 1);
  if (String(sourceOverrides.dockerArgs || '').trim()) input.dockerArgs = String(sourceOverrides.dockerArgs || '').trim();
  if (String(sourceOverrides.imageName || '').trim()) input.imageName = String(sourceOverrides.imageName || '').trim();
  if (Array.isArray(sourceOverrides.env) && sourceOverrides.env.length) {
    input.env = sourceOverrides.env
      .map((entry) => ({
        key: String(entry?.key || '').trim(),
        value: String(entry?.value || '')
      }))
      .filter((entry) => entry.key);
  }
  if (env.dataCenterId) input.dataCenterId = env.dataCenterId;
  const data = await runpodGraphqlRequest(env.apiKey, RUNPOD_CREATE_POD_MUTATION, { input });
  const pod = normalizeRunpodPod(data?.podFindAndDeployOnDemand || null);
  if (!pod) throw new Error('RunPod did not return a pod from create request.');
  return pod;
};

const createComfyPodViaRest = async (env = {}) => {
  const sourceOverrides = env.sourceSpec && typeof env.sourceSpec === 'object' ? env.sourceSpec : {};
  const portsSpec = String(env.ports || '').trim() || buildRunpodPortsSpec({ comfyPort: env.comfyPort, sourcePorts: [] });
  const ports = runpodPortsSpecToArray(portsSpec);
  const dataCenterId = String(env.dataCenterId || sourceOverrides.dataCenterId || '').trim();
  const requestedCloudType = String(env.cloudType || sourceOverrides.cloudType || '').trim().toUpperCase();
  const cloudType = requestedCloudType === 'COMMUNITY' ? 'COMMUNITY' : 'SECURE';
  const payload = {
    name: String(sourceOverrides.name || '').trim() || `comfyui-${Date.now()}`,
    cloudType,
    computeType: 'GPU',
    gpuCount: Math.max(1, Number(sourceOverrides.gpuCount || 1) || 1),
    gpuTypeIds: [env.gpuTypeId].map((entry) => String(entry || '').trim()).filter(Boolean),
    gpuTypePriority: 'availability',
    containerDiskInGb: Math.max(10, Number(sourceOverrides.containerDiskInGb || 50) || 50),
    minVCPUPerGPU: Math.max(1, Number(sourceOverrides.minVCPUPerGPU || sourceOverrides.minVcpuCount || 2) || 2),
    minRAMPerGPU: Math.max(1, Number(sourceOverrides.minRAMPerGPU || sourceOverrides.minMemoryInGb || 8) || 8),
    networkVolumeId: String(env.networkVolumeId || '').trim(),
    volumeMountPath: String(sourceOverrides.volumeMountPath || '').trim() || '/workspace',
    ports,
    supportPublicIp: sourceOverrides.supportPublicIp === false ? false : true,
    templateId: String(env.templateId || '').trim() || null
  };
  if (dataCenterId) {
    payload.dataCenterIds = [dataCenterId];
    payload.dataCenterPriority = 'availability';
  }
  const envObject = normalizeRunpodEnvObject(sourceOverrides.env);
  if (Object.keys(envObject).length) payload.env = envObject;
  const dockerStartCmd = Array.isArray(sourceOverrides.dockerStartCmd)
    ? sourceOverrides.dockerStartCmd.map((entry) => String(entry ?? ''))
    : [];
  const dockerEntrypoint = Array.isArray(sourceOverrides.dockerEntrypoint)
    ? sourceOverrides.dockerEntrypoint.map((entry) => String(entry ?? ''))
    : [];
  if (dockerStartCmd.length) payload.dockerStartCmd = dockerStartCmd;
  if (dockerEntrypoint.length) payload.dockerEntrypoint = dockerEntrypoint;
  if (String(sourceOverrides.imageName || '').trim()) payload.imageName = String(sourceOverrides.imageName || '').trim();
  if (sourceOverrides.interruptible === true) payload.interruptible = true;
  if (sourceOverrides.globalNetworking === true) payload.globalNetworking = true;
  if (!payload.gpuTypeIds.length) throw new Error('RunPod REST create requires a GPU type ID.');
  if (!payload.networkVolumeId) throw new Error('RunPod REST create requires a network volume ID.');
  const pod = normalizeRunpodPod(await runpodRestRequest(env.apiKey, '/pods', { method: 'POST', body: payload }));
  if (!pod) throw new Error('RunPod REST create did not return a pod.');
  return pod;
};

const getRunpodExposedSshEndpoint = (pod = null) => {
  let ports = Array.isArray(pod?.runtime?.ports) ? pod.runtime.ports : [];
  if (!ports.length) ports = deriveRuntimePortsFromRestPod(pod);
  const direct = ports.find((entry) => Number(entry?.privatePort || 0) === 22 && Number(entry?.publicPort || 0) > 0 && String(entry?.ip || '').trim());
  if (!direct) return null;
  return {
    host: String(direct.ip || '').trim(),
    port: Number(direct.publicPort || 0) || 0
  };
};

const getRunpodProxySshUsers = (pod = null) => {
  const podId = String(pod?.id || '').trim();
  if (!podId) return [];
  const hostCandidates = [
    pod?.machine?.podHostId,
    pod?.podHostId,
    pod?.machineId,
    pod?.machine?.id,
    pod?.machine?.hostId,
    pod?.hostId
  ]
    .map((value) => String(value || '').trim())
    .filter(Boolean);
  const users = [];
  hostCandidates.forEach((host) => {
    const cleanHost = String(host || '').trim();
    if (!cleanHost) return;
    if (cleanHost.startsWith(`${podId}-`)) users.push(cleanHost);
    else users.push(`${podId}-${cleanHost}`);
  });
  users.push(podId);
  const seen = new Set();
  return users.filter((entry) => {
    const key = String(entry || '').trim();
    if (!key || seen.has(key)) return false;
    seen.add(key);
    return true;
  });
};

const hydratePodForSsh = async (apiKey = '', pod = null) => {
  const base = pod && typeof pod === 'object' ? pod : null;
  const podId = String(base?.id || '').trim();
  if (!podId || !apiKey) return base;
  const currentHostId = String(base?.machine?.podHostId || '').trim();
  if (currentHostId) return base;
  const mergeWithBase = (candidate = null) => {
    if (!candidate || typeof candidate !== 'object') return base;
    const baseMachine = base && typeof base.machine === 'object' ? base.machine : {};
    const candMachine = candidate && typeof candidate.machine === 'object' ? candidate.machine : {};
    const mergedMachine = {
      ...baseMachine,
      ...candMachine
    };
    if (!mergedMachine.podHostId && baseMachine?.podHostId) mergedMachine.podHostId = baseMachine.podHostId;
    if (!mergedMachine.id && baseMachine?.id) mergedMachine.id = baseMachine.id;
    return {
      ...(base || {}),
      ...(candidate || {}),
      machine: mergedMachine
    };
  };
  try {
    const restPod = await runpodRestRequest(apiKey, `/pods/${encodeURIComponent(podId)}?includeMachine=true&includeNetworkVolume=true`);
    const restNormalized = normalizeRunpodPod(restPod);
    if (restNormalized?.id) return mergeWithBase(restNormalized);
  } catch (_err) {}
  try {
    const restPods = await runpodRestRequest(apiKey, '/pods?includeMachine=true&includeNetworkVolume=true');
    const list = (Array.isArray(restPods) ? restPods : []).map((entry) => normalizeRunpodPod(entry)).filter(Boolean);
    const match = list.find((entry) => String(entry?.id || '').trim() === podId);
    if (match?.id) return mergeWithBase(match);
  } catch (_err) {}
  return base;
};

const runSshCommand = async ({ sshArgs = [], timeoutMs = 60_000, timeoutMessage = 'SSH command timed out.', trace = null } = {}) => {
  const args = Array.isArray(sshArgs) ? sshArgs : [];
  if (!args.length) throw new Error('SSH command arguments are empty.');
  return await new Promise((resolve, reject) => {
    if (trace && typeof trace === 'object') {
      pushRunpodTerminalIo({
        type: 'command',
        mode: String(trace.mode || 'tcp').trim(),
        endpoint: String(trace.endpoint || '').trim(),
        command: String(trace.command || 'ssh').trim(),
        result: String(trace.result || 'start').trim() || 'start'
      });
    }
    const child = spawn('ssh', args, { stdio: ['ignore', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    const timer = setTimeout(() => {
      try {
        child.kill('SIGTERM');
      } catch (_err) {}
      if (trace && typeof trace === 'object') {
        pushRunpodTerminalIo({
          type: 'error',
          mode: String(trace.mode || 'tcp').trim(),
          endpoint: String(trace.endpoint || '').trim(),
          command: String(trace.command || 'ssh').trim(),
          result: 'timeout',
          stdout,
          stderr
        });
      }
      reject(new Error(timeoutMessage));
    }, Math.max(3_000, Number(timeoutMs || 60_000)));
    child.stdout.on('data', (chunk) => {
      stdout += chunk.toString();
    });
    child.stderr.on('data', (chunk) => {
      stderr += chunk.toString();
    });
    child.on('error', (err) => {
      clearTimeout(timer);
      if (trace && typeof trace === 'object') {
        pushRunpodTerminalIo({
          type: 'error',
          mode: String(trace.mode || 'tcp').trim(),
          endpoint: String(trace.endpoint || '').trim(),
          command: String(trace.command || 'ssh').trim(),
          result: String(err?.message || 'spawn error').trim() || 'spawn error',
          stdout,
          stderr
        });
      }
      reject(err);
    });
    child.on('close', (code) => {
      clearTimeout(timer);
      if (Number(code || 0) !== 0) {
        const detail = buildSshFailureMessage({
          code,
          stdout,
          stderr,
          fallback: `SSH exited with ${code}`
        });
        if (trace && typeof trace === 'object') {
          pushRunpodTerminalIo({
            type: 'error',
            mode: String(trace.mode || 'tcp').trim(),
            endpoint: String(trace.endpoint || '').trim(),
            command: String(trace.command || 'ssh').trim(),
            result: 'non-zero exit',
            code: Number(code || 0) || 0,
            stdout,
            stderr
          });
        }
        reject(new Error(detail));
        return;
      }
      if (trace && typeof trace === 'object') {
        pushRunpodTerminalIo({
          type: 'result',
          mode: String(trace.mode || 'tcp').trim(),
          endpoint: String(trace.endpoint || '').trim(),
          command: String(trace.command || 'ssh').trim(),
          result: 'ok',
          code: Number(code || 0) || 0,
          stdout,
          stderr
        });
      }
      resolve({ stdout, stderr });
    });
  });
};

const runSshViaRunpodProxyCommand = async ({ pod = null, keyPath = '', command = '', timeoutMs = 60_000 } = {}) => {
  const users = getRunpodProxySshUsers(pod);
  if (!users.length) throw new Error('Pod ID is required for RunPod proxy SSH.');
  let lastError = '';
  for (const user of users) {
    const sshArgs = [
      '-o',
      'BatchMode=yes',
      '-o',
      'StrictHostKeyChecking=no',
      '-o',
      'UserKnownHostsFile=/dev/null',
      '-o',
      'ServerAliveInterval=30',
      '-o',
      'ConnectTimeout=5',
      '-tt',
      '-i',
      keyPath,
      `${user}@ssh.runpod.io`
    ];
    try {
      pushRunpodTerminalIo({
        type: 'command',
        mode: 'proxy',
        endpoint: `${user}@ssh.runpod.io`,
        command: String(command || '').trim() || 'remote command',
        result: 'start'
      });
      const result = await new Promise((resolve, reject) => {
        const child = spawn('ssh', sshArgs, { stdio: ['pipe', 'pipe', 'pipe'] });
        let stdout = '';
        let stderr = '';
        let hasWrittenCommand = false;
        const timer = setTimeout(() => {
          try {
            child.kill('SIGTERM');
          } catch (_err) {}
          reject(new Error('SSH command timed out while launching ComfyUI via RunPod proxy.'));
        }, Math.max(3_000, Number(timeoutMs || 60_000)));
        const writeCommands = () => {
          if (hasWrittenCommand) return;
          hasWrittenCommand = true;
          try {
            child.stdin.write(`bash -lc ${quoteShellArg(command)}\n`);
            child.stdin.write('exit\n');
            child.stdin.end();
          } catch (_err) {}
        };
        child.stdout.on('data', (chunk) => {
          stdout += chunk.toString();
          writeCommands();
        });
        child.stderr.on('data', (chunk) => {
          stderr += chunk.toString();
          writeCommands();
        });
        child.on('spawn', () => {
          setTimeout(writeCommands, 300);
        });
        child.on('error', (err) => {
          clearTimeout(timer);
          reject(err);
        });
        child.on('close', (code) => {
          clearTimeout(timer);
          if (Number(code || 0) !== 0) {
            const detail = buildSshFailureMessage({
              code,
              stdout,
              stderr,
              fallback: `SSH exited with ${code}`
            });
            reject(new Error(detail));
            return;
          }
          resolve({ stdout, stderr });
        });
      });
      pushRunpodTerminalIo({
        type: 'result',
        mode: 'proxy',
        endpoint: `${user}@ssh.runpod.io`,
        command: String(command || '').trim() || 'remote command',
        result: 'ok',
        stdout: result?.stdout || '',
        stderr: result?.stderr || ''
      });
      return { ...result, proxyUser: user };
    } catch (err) {
      lastError = String(err?.message || 'unknown error').trim() || 'unknown error';
      pushRunpodTerminalIo({
        type: 'error',
        mode: 'proxy',
        endpoint: `${user}@ssh.runpod.io`,
        command: String(command || '').trim() || 'remote command',
        result: lastError
      });
    }
  }
  throw new Error(`ComfyUI launch SSH command failed via RunPod proxy SSH (users tried: ${users.join(', ')}): ${lastError}`);
};

const getRunpodPodRuntimePorts = (pod = null) => {
  const ports = Array.isArray(pod?.runtime?.ports) ? pod.runtime.ports : [];
  return ports
    .map((entry) => ({
      ip: String(entry?.ip || '').trim(),
      publicPort: Number(entry?.publicPort || 0) || 0,
      privatePort: Number(entry?.privatePort || 0) || 0,
      type: String(entry?.type || '').trim(),
      isIpPublic: !!entry?.isIpPublic
    }))
    .filter((entry) => entry.ip || entry.publicPort || entry.privatePort);
};

const buildRunpodSshMeta = ({ pod = null, sshKeyPath = '' } = {}) => {
  const keyPath = String(sshKeyPath || '').trim() || '~/.ssh/id_ed25519';
  const podId = String(pod?.id || '').trim();
  const proxyUsers = getRunpodProxySshUsers(pod);
  const proxyUser = String(proxyUsers[0] || podId || '').trim();
  const endpoint = getRunpodExposedSshEndpoint(pod);
  if (!endpoint?.host || !endpoint?.port) {
    const proxyCommand = proxyUser ? `ssh -i ${keyPath} ${proxyUser}@ssh.runpod.io` : '';
    return {
      available: false,
      host: '',
      port: 0,
      keyPath,
      command: proxyCommand,
      proxyHost: proxyUser ? 'ssh.runpod.io' : '',
      proxyUser
    };
  }
  const command = `ssh -i ${keyPath} root@${endpoint.host} -p ${endpoint.port}`;
  return {
    available: true,
    host: endpoint.host,
    port: endpoint.port,
    keyPath,
    command,
    proxyHost: proxyUser ? 'ssh.runpod.io' : '',
    proxyUser
  };
};

const runSshExposedTcpCommand = async ({ pod = null, sshKeyPath = '', command = '', timeoutMs = 60_000 } = {}) => {
  const keyPath = path.resolve(expandHomePath(String(sshKeyPath || '').trim() || '~/.ssh/id_ed25519'));
  if (!fs.existsSync(keyPath)) throw new Error(`SSH key not found: ${keyPath}`);
  const endpoint = getRunpodExposedSshEndpoint(pod);
  const endpointHost = String(endpoint?.host || '').trim();
  const endpointPort = Number(endpoint?.port || 0) || 0;
  if (!endpointHost || endpointPort <= 0) {
    throw new Error('No SSH-over-TCP endpoint for port 22. Expose TCP port 22 on the pod first.');
  }
  const sshArgs = [
    '-o',
    'BatchMode=yes',
    '-o',
    'StrictHostKeyChecking=no',
    '-o',
    'UserKnownHostsFile=/dev/null',
    '-o',
    'ServerAliveInterval=30',
    '-o',
    'ConnectTimeout=5',
    '-i',
    keyPath,
    `root@${endpointHost}`,
    '-p',
    String(endpointPort),
    `bash -lc ${quoteShellArg(command)}`
  ];
  try {
    return await runSshCommand({
      sshArgs,
      timeoutMs,
      timeoutMessage: 'SSH command timed out while launching ComfyUI.',
      trace: {
        mode: 'tcp',
        endpoint: `${endpointHost}:${endpointPort}`,
        command: String(command || '').trim() || 'remote command',
        result: 'start'
      }
    });
  } catch (directErr) {
    const directMsg =
      String(directErr?.message || `ComfyUI launch SSH command failed via SSH-over-TCP (${endpointHost}:${endpointPort}).`).trim() ||
      `ComfyUI launch SSH command failed via SSH-over-TCP (${endpointHost}:${endpointPort}).`;
    throw new Error(
      `SSH-over-TCP failed (${endpointHost}:${endpointPort}, key ${path.basename(keyPath)}): ${directMsg}`
    );
  }
};

const runComfySshPreflightChecks = async ({
  pod = null,
  sshKeyPath = '',
  timeoutMs = 30_000,
  onProgress = null,
  apiKey = '',
  fast = false
} = {}) => {
  const progress = typeof onProgress === 'function' ? onProgress : () => {};
  const emitProgress = ({ step = '', status = '', message = '' } = {}) => {
    const msg = String(message || '').trim();
    progress({ step: String(step || '').trim(), status: String(status || '').trim(), message: msg });
  };
  const podId = String(pod?.id || '').trim() || 'unknown';
  const runpodState = String(pod?.desiredStatus || '').trim() || 'unknown';
  let currentStep = 'pod_state';
  emitProgress({
    step: 'pod_state',
    status: 'running',
    message: `Preflight 1/6: pod ${podId} current RunPod state is ${runpodState}.`
  });
  try {
    emitProgress({
      step: 'pod_state',
      status: 'passed',
      message: `Preflight 1/6 passed: pod ${podId} is visible to the API.`
    });
    currentStep = 'ssh_endpoint';
    const keyPath = path.resolve(expandHomePath(String(sshKeyPath || '').trim() || '~/.ssh/id_ed25519'));
    if (!fs.existsSync(keyPath)) throw new Error(`SSH key not found: ${keyPath}`);
    const endpoint = getRunpodExposedSshEndpoint(pod);
    const endpointHost = String(endpoint?.host || '').trim();
    const endpointPort = Number(endpoint?.port || 0) || 0;
    if (!endpointHost || endpointPort <= 0) {
      emitProgress({
        step: 'ssh_endpoint',
        status: 'running',
        message: 'Preflight 2/6: SSH-over-TCP endpoint is not exposed yet. Trying RunPod proxy SSH fallback...'
      });
      try {
        const proxyProbe = await runSshViaRunpodProxyCommand({
          pod,
          keyPath,
          command: 'echo __ssh_ok__',
          timeoutMs: fast ? 4_000 : Math.min(25_000, Math.max(10_000, Number(timeoutMs || 0) || 30_000))
        });
        if (!String(proxyProbe?.stdout || '').includes('__ssh_ok__')) {
          throw new Error('RunPod proxy SSH did not return the expected probe response.');
        }
        emitProgress({
          step: 'ssh_endpoint',
          status: 'passed',
          message: 'Preflight 2/6 passed: TCP 22 is not exposed, but RunPod proxy SSH is available.'
        });
        emitProgress({
          step: 'ssh_auth',
          status: 'passed',
          message: 'Preflight 3/6 passed: SSH command execution is working via RunPod proxy SSH fallback.'
        });
        emitProgress({
          step: 'runtime_diagnostics',
          status: 'idle',
          message: fast
            ? 'Preflight 5/6 skipped in fast mode; launching through RunPod proxy SSH.'
            : 'Preflight 5/6 skipped because TCP 22 is not exposed; launching through RunPod proxy SSH.'
        });
        emitProgress({
          step: 'launch_handoff',
          status: 'passed',
          message: 'Preflight 6/6 complete: proxy SSH launch handoff ready.'
        });
        return { endpointHost: '', endpointPort: 0, keyPath, sshMode: 'proxy' };
      } catch (proxyErr) {
        throw new Error(
          `Pod SSH-over-TCP endpoint is unavailable and RunPod proxy SSH fallback failed: ${
            String(proxyErr?.message || 'unknown error').trim() || 'unknown error'
          }`
        );
      }
    }
    emitProgress({
      step: 'ssh_endpoint',
      status: 'passed',
      message: `Preflight 2/6 passed: SSH-over-TCP endpoint detected at ${endpointHost}:${endpointPort}.`
    });
    const buildBaseArgs = (host = '', port = 0) => [
      '-o',
      'BatchMode=yes',
      '-o',
      'StrictHostKeyChecking=no',
      '-o',
      'UserKnownHostsFile=/dev/null',
      '-o',
      'ServerAliveInterval=30',
      '-o',
      'ConnectTimeout=5',
      '-i',
      keyPath,
      `root@${String(host || '').trim()}`,
      '-p',
      String(Number(port || 0) || 0)
    ];
    currentStep = 'ssh_auth';
    emitProgress({
      step: 'ssh_auth',
      status: 'running',
      message: `Preflight 3/6: validating SSH key auth via TCP endpoint (${path.basename(keyPath)}).`
    });
    let authProbe = null;
    let lastAuthErr = '';
    let resolvedHost = endpointHost;
    let resolvedPort = endpointPort;
    let sshMode = 'tcp';
    const authStart = Date.now();
    const authTimeoutMs = fast ? Math.min(6_000, Math.max(4_000, Number(timeoutMs || 0) || 6_000)) : Math.max(12_000, Number(timeoutMs || 0) || 30_000);
    while (Date.now() - authStart < authTimeoutMs) {
      if (apiKey && podId && Date.now() - authStart > 2000) {
        try {
          const refreshedPod = await findPodSnapshotById(apiKey, podId);
          const refreshedEndpoint = getRunpodExposedSshEndpoint(refreshedPod);
          const refreshedHost = String(refreshedEndpoint?.host || '').trim();
          const refreshedPort = Number(refreshedEndpoint?.port || 0) || 0;
          if (refreshedHost && refreshedPort > 0 && (refreshedHost !== resolvedHost || refreshedPort !== resolvedPort)) {
            resolvedHost = refreshedHost;
            resolvedPort = refreshedPort;
            emitProgress({
              step: 'ssh_endpoint',
              status: 'running',
              message: `Preflight 2/6 update: SSH endpoint changed to ${resolvedHost}:${resolvedPort}.`
            });
          }
        } catch (_refreshErr) {}
      }
      try {
        authProbe = await runSshCommand({
          sshArgs: [...buildBaseArgs(resolvedHost, resolvedPort), `bash -lc ${quoteShellArg('echo __ssh_ok__')}`],
          timeoutMs: fast ? 5_000 : Math.min(12_000, Math.max(6_000, Number(timeoutMs || 0) || 30_000)),
          timeoutMessage: 'SSH preflight timed out while checking pod access.'
        });
        lastAuthErr = '';
        break;
      } catch (authErr) {
        lastAuthErr = String(authErr?.message || 'SSH authentication failed.').trim() || 'SSH authentication failed.';
        const transient = isSshEndpointNotReadyError(lastAuthErr);
        if (!transient) break;
        const elapsedSec = Math.max(0, Math.round((Date.now() - authStart) / 1000));
        emitProgress({
          step: 'ssh_auth',
          status: 'running',
          message: `Preflight 3/6: SSH endpoint not ready yet (${resolvedHost}:${resolvedPort}, ${elapsedSec}s). Retrying...`
        });
        await new Promise((resolve) => setTimeout(resolve, fast ? 1000 : 3000));
      }
    }
    if (lastAuthErr) {
      try {
        const proxyProbe = await runSshViaRunpodProxyCommand({
          pod,
          keyPath,
          command: 'echo __ssh_ok__',
          timeoutMs: fast ? 4_000 : Math.min(20_000, Math.max(8_000, Number(timeoutMs || 0) || 30_000))
        });
        if (String(proxyProbe?.stdout || '').includes('__ssh_ok__')) {
          sshMode = 'proxy';
          authProbe = proxyProbe;
          lastAuthErr = '';
          emitProgress({
            step: 'ssh_auth',
            status: 'running',
            message: 'Preflight 3/6: SSH-over-TCP refused, switched to RunPod proxy SSH fallback.'
          });
        }
      } catch (_proxyErr) {}
    }
    if (lastAuthErr) {
      if (isSshEndpointNotReadyError(lastAuthErr)) {
        throw new Error(`SSH endpoint not ready at ${resolvedHost}:${resolvedPort}. ${lastAuthErr}`.trim());
      }
      throw new Error(`SSH authentication failed at ${resolvedHost}:${resolvedPort}. ${lastAuthErr}`.trim());
    }
    if (!String(authProbe?.stdout || '').includes('__ssh_ok__')) {
      throw new Error('SSH preflight could not verify pod terminal access.');
    }
    emitProgress({
      step: 'ssh_auth',
      status: 'passed',
      message: sshMode === 'proxy'
        ? 'Preflight 3/6 passed: SSH command execution is working via RunPod proxy SSH fallback.'
        : 'Preflight 3/6 passed: SSH command execution is working.'
    });

    const runRemoteProbe = async (command = '', timeoutMessage = 'SSH preflight timed out.') => {
      if (sshMode === 'proxy') {
        return await runSshViaRunpodProxyCommand({
          pod,
          keyPath,
          command,
          timeoutMs
        });
      }
      return await runSshCommand({
        sshArgs: [...buildBaseArgs(resolvedHost, resolvedPort), `bash -lc ${quoteShellArg(command)}`],
        timeoutMs,
        timeoutMessage
      });
    };

    currentStep = 'workspace_paths';
    emitProgress({
      step: 'workspace_paths',
      status: 'running',
      message: 'Preflight 4/6: checking /workspace/ComfyUI and /workspace/venvs/comfyui/bin/python...'
    });
    let workspaceTimedOut = false;
    try {
      const fsProbe = await runRemoteProbe(
        'if [ -d /workspace/ComfyUI ] && [ -x /workspace/venvs/comfyui/bin/python ]; then echo __paths_ok__; else echo __paths_missing__; exit 7; fi',
        'SSH preflight timed out while checking ComfyUI paths.'
      );
      if (!String(fsProbe?.stdout || '').includes('__paths_ok__')) {
        throw new Error('ComfyUI preflight failed: missing /workspace/ComfyUI or /workspace/venvs/comfyui/bin/python.');
      }
      emitProgress({
        step: 'workspace_paths',
        status: 'passed',
        message: 'Preflight 4/6 passed: required /workspace paths exist.'
      });
    } catch (fsErr) {
      const fsMsg = String(fsErr?.message || 'ComfyUI path check failed.').trim() || 'ComfyUI path check failed.';
      const isPathTimeout = /timed out while checking ComfyUI paths/i.test(fsMsg);
      if (!(fast && isPathTimeout)) {
        throw fsErr;
      }
      workspaceTimedOut = true;
      emitProgress({
        step: 'workspace_paths',
        status: 'running',
        message: 'Preflight 4/6 timed out in fast mode; continuing with launch checks and relying on runtime health/launch verification.'
      });
    }

    if (fast) {
      emitProgress({
        step: 'runtime_diagnostics',
        status: 'idle',
        message: 'Preflight 5/6 skipped in fast mode; launching immediately.'
      });
      currentStep = 'launch_handoff';
      emitProgress({
        step: 'launch_handoff',
        status: 'passed',
        message: workspaceTimedOut
          ? 'Preflight 6/6 complete: fast launch handoff ready (workspace timeout tolerated in fast mode).'
          : 'Preflight 6/6 complete: fast launch handoff ready.'
      });
      return { endpointHost: resolvedHost, endpointPort: resolvedPort, keyPath, sshMode };
    }

    currentStep = 'runtime_diagnostics';
    emitProgress({
      step: 'runtime_diagnostics',
      status: 'running',
      message: 'Preflight 5/6: collecting remote runtime diagnostics for port 8188 and ComfyUI logs...'
    });
    const runtimeProbe = await runRemoteProbe(
      `
PORT_PID=""
if command -v lsof >/dev/null 2>&1; then
  PORT_PID="$(lsof -ti tcp:${Number(8188)} 2>/dev/null | head -n1 || true)"
elif command -v ss >/dev/null 2>&1; then
  PORT_PID="$(ss -ltnp 2>/dev/null | awk '/:${Number(8188)} / {print $NF}' | head -n1 || true)"
fi
MAIN_PID="$(pgrep -f "python main.py" | head -n1 || true)"
echo "__diag__ port8188=\${PORT_PID:-none} comfyMain=\${MAIN_PID:-none}"
if [ -f /tmp/comfyui.log ]; then
  echo "__log_tail__ $(tail -n 2 /tmp/comfyui.log | tr '\\n' '|' | sed 's/|$//')"
elif [ -f /workspace/ComfyUI/comfyui.log ]; then
  echo "__log_tail__ $(tail -n 2 /workspace/ComfyUI/comfyui.log | tr '\\n' '|' | sed 's/|$//')"
else
  echo "__log_tail__ none"
fi
`,
      'SSH preflight timed out while reading remote diagnostics.'
    );
    const runtimeLine = String(runtimeProbe?.stdout || '')
      .split(/\r?\n/)
      .map((line) => String(line || '').trim())
      .find((line) => line.startsWith('__diag__'));
    const runtimeSummary = runtimeLine ? runtimeLine.replace('__diag__', '').trim() : 'port8188=unknown comfyMain=unknown';
    const logLine = String(runtimeProbe?.stdout || '')
      .split(/\r?\n/)
      .map((line) => String(line || '').trim())
      .find((line) => line.startsWith('__log_tail__'));
    const logSummaryRaw = logLine ? logLine.replace('__log_tail__', '').trim() : 'none';
    const logSummary = sanitizeSshOutput(logSummaryRaw.replace(/\|/g, ' | '), 220) || 'none';
    emitProgress({
      step: 'runtime_diagnostics',
      status: 'passed',
      message: `Preflight 5/6 result: ${runtimeSummary}. comfyui.log tail: ${logSummary}.`
    });
    currentStep = 'launch_handoff';
    emitProgress({
      step: 'launch_handoff',
      status: 'passed',
      message: 'Preflight 6/6 complete: launching ComfyUI command now.'
    });
    return { endpointHost, endpointPort, keyPath };
  } catch (err) {
    const msg = String(err?.message || 'Preflight failed.').trim() || 'Preflight failed.';
    emitProgress({
      step: currentStep,
      status: 'failed',
      message: msg
    });
    throw err;
  }
};

const normalizeComfyVramMode = (value = 'normal') => {
  const mode = String(value || '').trim().toLowerCase();
  if (mode === 'high' || mode === 'highvram') return 'high';
  if (mode === 'low' || mode === 'lowvram') return 'low';
  return 'normal';
};

const getComfyVramLaunchArg = (mode = 'normal') => {
  const normalized = normalizeComfyVramMode(mode);
  if (normalized === 'high') return '--highvram';
  if (normalized === 'low') return '--lowvram';
  return '';
};

const buildComfyLaunchCommand = (port = 8188, vramMode = 'normal', { safeMode = false } = {}) => {
  const vramArg = getComfyVramLaunchArg(vramMode);
  const vramLabel = normalizeComfyVramMode(vramMode);
  const runtimeDir = safeMode ? '/tmp/ComfyUI-runtime' : '/workspace/ComfyUI';
  const userDir = safeMode ? '/tmp/comfyui-runtime-user' : '';
  const dbPath = safeMode ? `${userDir}/comfyui.db` : '';
  const logPath = safeMode ? '/tmp/comfyui.log' : '/workspace/ComfyUI/comfyui.log';
  const pidPath = safeMode ? '/tmp/comfyui.pid' : '/workspace/ComfyUI/comfyui.pid';
  const safeArgs = safeMode
    ? `--disable-all-custom-nodes --disable-manager-ui --disable-cuda-malloc --disable-async-offload --disable-pinned-memory --user-directory ${userDir} --database-url sqlite:///${dbPath}`
    : '--enable-manager';
  const launchLabel = safeMode ? 'safe mode, custom nodes disabled' : 'normal mode';
  const safeModePrep = safeMode
    ? `
rm -rf /tmp/ComfyUI-runtime /tmp/comfyui-runtime-user /tmp/comfy-pycache
mkdir -p /tmp/ComfyUI-runtime /tmp/comfyui-runtime-user
cd /workspace/ComfyUI
ROOT_FILES="$(find . -maxdepth 1 -type f \\( -name '*.py' -o -name '*.ini' -o -name '*.toml' -o -name '*.yaml' -o -name '*.yml' -o -name '*.txt' -o -name '*.json' -o -name 'openapi.yaml' -o -name 'LICENSE' -o -name 'README.md' \\) -printf '%P\\n')"
tar \
  --exclude='*/__pycache__' \
  --exclude='*/.pytest_cache' \
  --exclude='*.pyc' \
  -cf - \
  $ROOT_FILES \
  alembic_db api_server app comfy comfy_api comfy_api_nodes comfy_config comfy_execution comfy_extras middleware utils web \
  2>/tmp/comfyui-runtime-copy.err | tar -xf - -C /tmp/ComfyUI-runtime
mkdir -p /tmp/ComfyUI-runtime/models /tmp/ComfyUI-runtime/input /tmp/ComfyUI-runtime/output /tmp/ComfyUI-runtime/user /tmp/ComfyUI-runtime/custom_nodes
if [ -d /workspace/ComfyUI/models ]; then
  rm -rf /tmp/ComfyUI-runtime/models
  ln -s /workspace/ComfyUI/models /tmp/ComfyUI-runtime/models
fi
mkdir -p /tmp/comfyui-runtime-user/default
if [ -d /workspace/ComfyUI/user/default/workflows ]; then
  rm -rf /tmp/comfyui-runtime-user/default/workflows
  ln -s /workspace/ComfyUI/user/default/workflows /tmp/comfyui-runtime-user/default/workflows
fi
if [ -f /workspace/ComfyUI/user/default/comfy.settings.json ] && [ ! -f /tmp/comfyui-runtime-user/default/comfy.settings.json ]; then
  cp -a /workspace/ComfyUI/user/default/comfy.settings.json /tmp/comfyui-runtime-user/default/comfy.settings.json 2>/dev/null || true
fi
`
    : '';
  const pythonEnv = safeMode ? 'PYTHONDONTWRITEBYTECODE=1 PYTHONPYCACHEPREFIX=/tmp/comfy-pycache ' : '';
  return `
set -e
if [ ! -d /workspace/ComfyUI ]; then
  echo "Missing /workspace/ComfyUI"
  exit 2
fi
if [ ! -x /workspace/venvs/comfyui/bin/python ]; then
  echo "Missing /workspace/venvs/comfyui/bin/python"
  exit 3
fi
# Stop stale ComfyUI processes too. A hung main.py can exist without binding ${Number(port || 8188)}, which made
# the app think launch succeeded while the HTTP server never started.
EXISTING_PIDS="$(pgrep -f '^python main.py' | tr '\n' ' ')"
for pid in $EXISTING_PIDS; do
  if [ "$pid" != "$$" ]; then
    kill "$pid" 2>/dev/null || true
  fi
done
sleep 1
EXISTING_PIDS="$(pgrep -f '^python main.py' | tr '\n' ' ')"
for pid in $EXISTING_PIDS; do
  if [ "$pid" != "$$" ]; then
    kill -9 "$pid" 2>/dev/null || true
  fi
done
if command -v fuser >/dev/null 2>&1; then
  fuser -k ${Number(port || 8188)}/tcp || true
fi
if command -v lsof >/dev/null 2>&1; then
  lsof -ti tcp:${Number(port || 8188)} 2>/dev/null | xargs -r kill -9 || true
fi
${safeModePrep}
cd ${runtimeDir}
source /workspace/venvs/comfyui/bin/activate
${safeMode ? `rm -f ${dbPath} ${dbPath}-journal ${dbPath}-wal ${dbPath}-shm ${logPath} 2>/dev/null || true` : ''}
echo "Launching ComfyUI (${launchLabel}) with VRAM mode: ${vramLabel}${vramArg ? ` (${vramArg})` : ' (default scheduler)'}"
${pythonEnv}nohup python main.py --listen 0.0.0.0 --port ${Number(port || 8188)} --disable-auto-launch ${safeArgs} ${vramArg} > ${logPath} 2>&1 &
COMFY_PID="$!"
echo "$COMFY_PID" > ${pidPath}
${safeMode ? `echo "$COMFY_PID" > /workspace/ComfyUI/comfyui.pid 2>/dev/null || true` : ''}
sleep 2
if ! kill -0 "$COMFY_PID" >/dev/null 2>&1; then
  echo "ComfyUI process did not stay running"
  tail -n 80 ${logPath} || true
  exit 4
fi
echo "ComfyUI launch command completed; pid=$COMFY_PID"
`.trim();
};

const mergeComfyDeployConfig = (target = {}, candidate = null) => {
  const next = target && typeof target === 'object' ? target : {};
  if (!candidate || typeof candidate !== 'object') return next;
  if (!next.templateId) next.templateId = resolveRunpodTemplateId(candidate);
  if (!next.networkVolumeId) next.networkVolumeId = resolveRunpodNetworkVolumeId(candidate);
  if (!next.gpuTypeId) next.gpuTypeId = resolveRunpodGpuTypeId(candidate);
  if (!next.dataCenterId) next.dataCenterId = resolveRunpodDataCenterId(candidate);
  return next;
};

const resolveComfyDeployConfig = async (env = {}, pod = null) => {
  const currentState = loadRunpodComfyState();
  const next = mergeComfyDeployConfig(
    {
      templateId: String(env.templateId || currentState.templateId || '').trim(),
      networkVolumeId: String(env.networkVolumeId || currentState.networkVolumeId || '').trim(),
      gpuTypeId: String(env.gpuTypeId || currentState.gpuTypeId || '').trim(),
      dataCenterId: String(env.dataCenterId || currentState.dataCenterId || '').trim()
    },
    pod
  );
  if (next.templateId && next.networkVolumeId && next.gpuTypeId) return next;

  if (env.podId) {
    try {
      const restPod = await runpodRestRequest(
        env.apiKey,
        `/pods/${encodeURIComponent(String(env.podId || '').trim())}?includeMachine=true&includeNetworkVolume=true`
      );
      mergeComfyDeployConfig(next, restPod);
    } catch (_err) {}
  }
  if (next.templateId && next.networkVolumeId && next.gpuTypeId) return next;

  if (!env.podId) {
    const recent = await getMostRecentPodSnapshot(env.apiKey);
    if (recent?.id) env.podId = String(recent.id).trim();
  }
  try {
    const listData = await runpodGraphqlRequest(env.apiKey, RUNPOD_LIST_PODS_QUERY, {});
    const pods = extractRunpodPods(listData);
    const best =
      pods.find((entry) => String(entry?.id || '').trim() === String(env.podId || '').trim()) ||
      pods.find((entry) => String(entry?.networkVolumeId || '').trim() && String(entry?.templateId || '').trim()) ||
      pods[0];
    if (best) {
      mergeComfyDeployConfig(next, best);
    }
  } catch (_err) {}
  if (!(next.templateId && next.networkVolumeId && next.gpuTypeId)) {
    try {
      const restPods = await runpodRestRequest(env.apiKey, '/pods?includeMachine=true&includeNetworkVolume=true');
      const list = Array.isArray(restPods) ? restPods : [];
      const best =
        list.find((entry) => String(entry?.id || '').trim() === String(env.podId || '').trim()) ||
        list.find((entry) => resolveRunpodNetworkVolumeId(entry) && resolveRunpodGpuTypeId(entry)) ||
        list[0];
      if (best) {
        mergeComfyDeployConfig(next, best);
      }
    } catch (_err) {}
  }
  return next;
};

const createMigratedPodFromSource = async ({
  apiKey = '',
  sourcePodId = '',
  comfyPort = 8188,
  preferredDataCenterId = '',
  preferredGpuTypeId = ''
} = {}) => {
  const cleanSourcePodId = String(sourcePodId || '').trim();
  const cleanPreferredGpuTypeId = String(preferredGpuTypeId || '').trim();
  if (!cleanSourcePodId) throw new Error('Source pod ID is required for automatic migration.');
  const sourceRestPod = await runpodRestRequest(
    apiKey,
    `/pods/${encodeURIComponent(cleanSourcePodId)}?includeMachine=true&includeNetworkVolume=true`
  );
  const sourceSnapshot = normalizeRunpodPod(sourceRestPod || {});
  if (!sourceSnapshot) throw new Error(`Could not load source pod "${cleanSourcePodId}" for migration.`);

  const config = mergeComfyDeployConfig(
    {
      templateId: '',
      networkVolumeId: '',
      gpuTypeId: '',
      dataCenterId: String(preferredDataCenterId || '').trim()
    },
    sourceRestPod
  );
  mergeComfyDeployConfig(config, sourceSnapshot);
  if (cleanPreferredGpuTypeId) config.gpuTypeId = cleanPreferredGpuTypeId;
  if (!config.templateId || !config.networkVolumeId || !config.gpuTypeId) {
    const resolved = await resolveComfyDeployConfig(
      {
        apiKey,
        podId: cleanSourcePodId,
        templateId: config.templateId,
        networkVolumeId: config.networkVolumeId,
        gpuTypeId: config.gpuTypeId,
        dataCenterId: config.dataCenterId
      },
      sourceSnapshot
    );
    mergeComfyDeployConfig(config, resolved);
    if (cleanPreferredGpuTypeId) config.gpuTypeId = cleanPreferredGpuTypeId;
  }
  if (!config.templateId || !config.networkVolumeId || !config.gpuTypeId) {
    throw new Error('Automatic migration requires templateId, networkVolumeId, and gpuTypeId on the source pod.');
  }
  const sourceRuntimePorts = Array.isArray(sourceSnapshot?.runtime?.ports) ? sourceSnapshot.runtime.ports : [];
  const sourcePortSpecsFromRuntime = sourceRuntimePorts
    .map((entry) => {
      const privatePort = Number(entry?.privatePort || 0) || 0;
      if (!privatePort) return '';
      const type = String(entry?.type || '').trim().toLowerCase() || (privatePort === 22 ? 'tcp' : 'http');
      return `${privatePort}/${type}`;
    })
    .filter(Boolean);
  const sourcePortSpecs = [
    ...(Array.isArray(sourceRestPod?.ports) ? sourceRestPod.ports : []),
    ...(Array.isArray(sourceSnapshot?.ports) ? sourceSnapshot.ports : []),
    ...sourcePortSpecsFromRuntime
  ];
  const portsSpec = buildRunpodPortsSpec({
    comfyPort,
    sourcePorts: sourcePortSpecs
  });
  const sourceSpec = {
    name: String(sourceRestPod?.name || '').trim() || `comfyui-${Date.now()}`,
    cloudType: String(sourceRestPod?.cloudType || sourceRestPod?.cloud?.type || '').trim().toUpperCase() || 'ALL',
    gpuCount: Math.max(1, Number(sourceRestPod?.gpuCount || 1) || 1),
    volumeInGb: Number(sourceRestPod?.volumeInGb || sourceRestPod?.volumeGb || 0) || 0,
    containerDiskInGb: Math.max(10, Number(sourceRestPod?.containerDiskInGb || sourceRestPod?.containerDiskGb || 40) || 40),
    minVcpuCount: Math.max(1, Number(sourceRestPod?.minVcpuCount || sourceRestPod?.vcpuCount || 2) || 2),
    minMemoryInGb: Math.max(2, Number(sourceRestPod?.minMemoryInGb || sourceRestPod?.memoryInGb || 15) || 15),
    volumeMountPath: String(
      sourceRestPod?.volumeMountPath ||
        sourceRestPod?.networkVolumeMountPath ||
        sourceRestPod?.networkVolume?.mountPath ||
        '/workspace'
    ).trim() || '/workspace',
    dockerArgs: String(sourceRestPod?.dockerArgs || '').trim(),
    dockerStartCmd: Array.isArray(sourceRestPod?.dockerStartCmd) ? sourceRestPod.dockerStartCmd : [],
    dockerEntrypoint: Array.isArray(sourceRestPod?.dockerEntrypoint) ? sourceRestPod.dockerEntrypoint : [],
    imageName: String(sourceRestPod?.imageName || sourceRestPod?.image || '').trim(),
    dataCenterId: String(config.dataCenterId || sourceRestPod?.dataCenterId || sourceRestPod?.machine?.dataCenterId || '').trim(),
    supportPublicIp: sourceRestPod?.supportPublicIp !== false,
    interruptible: sourceRestPod?.interruptible === true,
    globalNetworking: sourceRestPod?.globalNetworking === true,
    minRAMPerGPU: Number(sourceRestPod?.minRAMPerGPU || 0) || 0,
    minVCPUPerGPU: Number(sourceRestPod?.minVCPUPerGPU || 0) || 0,
    env: Array.isArray(sourceRestPod?.env)
      ? sourceRestPod.env
      : sourceRestPod?.env && typeof sourceRestPod.env === 'object'
      ? sourceRestPod.env
      : Array.isArray(sourceRestPod?.environment)
      ? sourceRestPod.environment
      : sourceRestPod?.environment && typeof sourceRestPod.environment === 'object'
      ? sourceRestPod.environment
      : []
  };

  let pod = null;
  let usedDataCenterId = String(config.dataCenterId || '').trim();
  let usedCloudType = '';
  const sourceCloudType = String(sourceSpec.cloudType || '').trim().toUpperCase();
  const cloudTypeCandidates = [
    sourceCloudType === 'COMMUNITY' || sourceCloudType === 'SECURE' ? sourceCloudType : '',
    'SECURE',
    'COMMUNITY'
  ].filter((entry, index, list) => entry && list.indexOf(entry) === index);
  const dcCandidates = [String(config.dataCenterId || '').trim(), ''].filter((entry, index, list) => index === 0 || entry !== list[0]);
  const attemptErrors = [];
  for (const cloudType of cloudTypeCandidates) {
    for (const dataCenterId of dcCandidates) {
      try {
        pod = await createComfyPodViaRest({
          apiKey,
          templateId: config.templateId,
          networkVolumeId: config.networkVolumeId,
          gpuTypeId: config.gpuTypeId,
          dataCenterId,
          cloudType,
          comfyPort,
          ports: portsSpec,
          sourceSpec
        });
        usedDataCenterId = dataCenterId;
        usedCloudType = cloudType;
        break;
      } catch (err) {
        const msg = String(err?.message || '').trim() || 'unknown create error';
        attemptErrors.push(`${cloudType}${dataCenterId ? `/${dataCenterId}` : '/auto'}: ${msg}`);
        const shouldTryNext =
          /(gpu|capacity|available|out of stock|insufficient|allocation|datacenter|data center|zone|region|network volume|cloud)/i.test(msg);
        if (!shouldTryNext) {
          throw err;
        }
      }
    }
    if (pod) break;
  }
  if (!pod) {
    throw new Error(
      `Could not create replacement pod on ${config.gpuTypeId}. Attempts: ${attemptErrors.slice(0, 6).join(' | ') || 'none'}`
    );
  }
  const parity = {
    sourcePodId: cleanSourcePodId,
    newPodId: String(pod?.id || '').trim(),
    copied: {
      templateId: config.templateId,
      networkVolumeId: config.networkVolumeId,
      gpuTypeId: config.gpuTypeId,
      dataCenterId: usedDataCenterId || '(auto)',
      cloudType: usedCloudType || '(auto)',
      ports: portsSpec,
      volumeMountPath: String(sourceSpec.volumeMountPath || '/workspace').trim(),
      imageName: String(sourceSpec.imageName || '').trim(),
      gpuCount: Number(sourceSpec.gpuCount || 1) || 1,
      containerDiskInGb: Number(sourceSpec.containerDiskInGb || 0) || 0,
      minVcpuCount: Number(sourceSpec.minVcpuCount || 0) || 0,
      minMemoryInGb: Number(sourceSpec.minMemoryInGb || 0) || 0
    }
  };
  return { pod, sourceSnapshot, config: { ...config, dataCenterId: usedDataCenterId, cloudType: usedCloudType, ports: portsSpec }, parity };
};

const runLocalProcessCapture = async ({ command = '', args = [], timeoutMs = 120_000 } = {}) =>
  new Promise((resolve, reject) => {
    const cmd = String(command || '').trim();
    if (!cmd) {
      reject(new Error('Missing command.'));
      return;
    }
    const argList = Array.isArray(args) ? args.map((entry) => String(entry ?? '')) : [];
    const child = spawn(cmd, cmd === 'ffmpeg' ? sanitizeFfmpegArgs(argList) : argList, {
      stdio: ['ignore', 'pipe', 'pipe']
    });
    let stdout = '';
    let stderr = '';
    const timer = setTimeout(() => {
      try {
        child.kill('SIGKILL');
      } catch (_err) {}
      reject(new Error(`${cmd} timed out.`));
    }, Math.max(5_000, Number(timeoutMs || 120_000)));
    child.stdout.on('data', (chunk) => {
      stdout += chunk?.toString?.() || '';
    });
    child.stderr.on('data', (chunk) => {
      stderr += chunk?.toString?.() || '';
    });
    child.on('error', (err) => {
      clearTimeout(timer);
      reject(err);
    });
    child.on('close', (code) => {
      clearTimeout(timer);
      resolve({ code: Number(code || 0) || 0, stdout, stderr });
    });
  });

const getAudioDurationSeconds = async (audioPath = '') => {
  const target = path.resolve(expandHomePath(String(audioPath || '').trim()));
  if (!target || !fs.existsSync(target)) throw new Error(`Audio file not found: ${target || audioPath}`);
  const probe = await runLocalProcessCapture({
    command: 'ffprobe',
    args: ['-v', 'error', '-show_entries', 'format=duration', '-of', 'default=noprint_wrappers=1:nokey=1', target],
    timeoutMs: 25_000
  });
  if (probe.code !== 0) {
    throw new Error(`ffprobe failed while reading audio duration: ${String(probe.stderr || probe.stdout || '').trim() || 'unknown error'}`);
  }
  const sec = Number(String(probe.stdout || '').trim());
  if (!Number.isFinite(sec) || sec <= 0) throw new Error('Could not determine audio duration.');
  return sec;
};

const detectAudioSilenceRanges = async (audioPath = '', { noiseDb = -34, minSilenceSec = 0.22 } = {}) => {
  const target = path.resolve(expandHomePath(String(audioPath || '').trim()));
  const noise = Number.isFinite(Number(noiseDb)) ? Number(noiseDb) : -34;
  const silenceMin = Number.isFinite(Number(minSilenceSec)) ? Number(minSilenceSec) : 0.22;
  const run = await runLocalProcessCapture({
    command: 'ffmpeg',
    args: [
      '-hide_banner',
      '-i',
      target,
      '-af',
      `silencedetect=n=${noise}dB:d=${Math.max(0.05, silenceMin)}`,
      '-f',
      'null',
      '-'
    ],
    timeoutMs: 120_000
  });
  const log = `${run.stdout || ''}\n${run.stderr || ''}`;
  const lines = log.split(/\r?\n/);
  const silences = [];
  let lastStart = null;
  for (const rawLine of lines) {
    const line = String(rawLine || '');
    const startMatch = line.match(/silence_start:\s*([0-9.]+)/i);
    if (startMatch) {
      lastStart = Number(startMatch[1]);
      continue;
    }
    const endMatch = line.match(/silence_end:\s*([0-9.]+)\s*\|\s*silence_duration:\s*([0-9.]+)/i);
    if (!endMatch) continue;
    const end = Number(endMatch[1]);
    const duration = Number(endMatch[2]);
    const start = Number.isFinite(lastStart) ? Number(lastStart) : end - duration;
    if (Number.isFinite(start) && Number.isFinite(end) && end > start) {
      silences.push({
        start: Math.max(0, start),
        end: Math.max(0, end),
        duration: Math.max(0, Number.isFinite(duration) ? duration : end - start)
      });
    }
    lastStart = null;
  }
  return silences;
};

const buildSpeechAwareAudioWindows = ({
  durationSec = 0,
  silences = [],
  maxSegmentSec = 7
} = {}) => {
  const total = Math.max(0.01, Number(durationSec || 0));
  const maxSec = Math.max(1, Math.min(7, Number(maxSegmentSec || 7)));
  if (total <= maxSec) return [{ start: 0, end: total }];
  const silenceMidpoints = (Array.isArray(silences) ? silences : [])
    .map((entry) => {
      const start = Number(entry?.start || 0);
      const end = Number(entry?.end || 0);
      return end > start ? start + (end - start) / 2 : NaN;
    })
    .filter((value) => Number.isFinite(value) && value > 0 && value < total)
    .sort((a, b) => a - b);
  const windows = [];
  let cursor = 0;
  const minSegmentSec = 0.8;
  while (cursor < total - 0.01) {
    const remaining = total - cursor;
    if (remaining <= maxSec) {
      windows.push({ start: cursor, end: total });
      break;
    }
    const target = cursor + maxSec;
    const earliestCut = cursor + minSegmentSec;
    const candidates = silenceMidpoints.filter((point) => point >= earliestCut && point <= target + 0.001);
    let cut = candidates.length ? candidates[candidates.length - 1] : target;
    if (!Number.isFinite(cut) || cut <= cursor + 0.2) cut = Math.min(total, cursor + maxSec);
    if (cut - cursor > maxSec + 0.001) cut = cursor + maxSec;
    windows.push({ start: cursor, end: cut });
    cursor = cut;
  }
  if (!windows.length) windows.push({ start: 0, end: Math.min(total, maxSec) });
  const normalized = [];
  for (const win of windows) {
    const start = Math.max(0, Number(win?.start || 0));
    const end = Math.min(total, Math.max(start + 0.2, Number(win?.end || 0)));
    if (end - start < 0.15) continue;
    normalized.push({ start, end });
  }
  return normalized.length ? normalized : [{ start: 0, end: Math.min(total, maxSec) }];
};

const splitAudioForComfy = async ({
  audioPath = '',
  maxSegmentSec = 7,
  singleSegmentSec = 0,
  fullAudioMode = false,
  leadingSilenceSec = 1.5,
  trimStartSec = 0,
  trimEndSec = 0,
  noiseDb = -34,
  minSilenceSec = 0.22
} = {}) => {
  const sourcePath = path.resolve(expandHomePath(String(audioPath || '').trim()));
  if (!sourcePath || !fs.existsSync(sourcePath)) throw new Error('Audio file not found.');
  const totalDurationSec = await getAudioDurationSeconds(sourcePath);
  const normalizedTrimStartSec = Math.max(0, Math.min(totalDurationSec, Number(trimStartSec || 0) || 0));
  const normalizedTrimEndSecRaw = Number.isFinite(Number(trimEndSec)) ? Number(trimEndSec) : totalDurationSec;
  const normalizedTrimEndSec = Math.max(normalizedTrimStartSec + 0.05, Math.min(totalDurationSec, normalizedTrimEndSecRaw || totalDurationSec));
  const selectedDurationSec = Math.max(0.05, normalizedTrimEndSec - normalizedTrimStartSec);
  const forcedSingleSegmentSec = Math.max(0, Number(singleSegmentSec || 0) || 0);
  const useFullAudio = !!fullAudioMode;
  const normalizedLeadingSilenceSec = Math.max(0, Math.min(4, Math.round((Number(leadingSilenceSec || 0) || 0) * 10) / 10));
  const silencesRaw =
    forcedSingleSegmentSec > 0 || useFullAudio ? [] : await detectAudioSilenceRanges(sourcePath, { noiseDb, minSilenceSec });
  const silences = silencesRaw
    .map((entry) => {
      const start = Math.max(normalizedTrimStartSec, Number(entry?.start || 0));
      const end = Math.min(normalizedTrimEndSec, Number(entry?.end || 0));
      if (!(end > start)) return null;
      return {
        start: Math.max(0, start - normalizedTrimStartSec),
        end: Math.max(0, end - normalizedTrimStartSec),
        duration: Math.max(0, end - start)
      };
    })
    .filter(Boolean);
  const windows =
    useFullAudio
      ? [{ start: 0, end: selectedDurationSec }]
      : forcedSingleSegmentSec > 0
      ? [{ start: 0, end: Math.min(selectedDurationSec, forcedSingleSegmentSec) }]
      : buildSpeechAwareAudioWindows({
          durationSec: selectedDurationSec,
          silences,
          maxSegmentSec
        });
  fs.mkdirSync(COMFY_AUDIO_SEGMENTS_CACHE_DIR, { recursive: true });
  const tmpRoot = fs.mkdtempSync(path.join(COMFY_AUDIO_SEGMENTS_CACHE_DIR, 'comfy-audio-'));
  const ext = path.extname(sourcePath || '').trim() || '.m4a';
  const baseName = path.basename(sourcePath, ext).replace(/[^\w.-]+/g, '_') || 'audio';
  const segments = [];
  for (let i = 0; i < windows.length; i += 1) {
    const win = windows[i] || {};
    const relativeStart = Math.max(0, Number(win.start || 0));
    const relativeEnd = Math.min(selectedDurationSec, Math.max(relativeStart + 0.2, Number(win.end || 0)));
    const rawStart = normalizedTrimStartSec + relativeStart;
    const rawEnd = Math.min(normalizedTrimEndSec, normalizedTrimStartSec + relativeEnd);
    const rawDurationSec = Math.max(0.2, rawEnd - rawStart);
    const delayedDurationSec = rawDurationSec + normalizedLeadingSilenceSec;
    const targetLengthSec =
      useFullAudio
        ? Math.max(1, Math.ceil(selectedDurationSec + normalizedLeadingSilenceSec))
        : forcedSingleSegmentSec > 0
        ? Math.max(1, Math.ceil(Math.min(forcedSingleSegmentSec, selectedDurationSec) + normalizedLeadingSilenceSec))
        : Math.max(1, Math.ceil(delayedDurationSec));
    const outputPath = path.join(tmpRoot, `${baseName}-seg-${String(i + 1).padStart(2, '0')}.m4a`);
    const delayMs = Math.round(normalizedLeadingSilenceSec * 1000);
    const padDurSec = Math.max(0, targetLengthSec - delayedDurationSec);
    const audioFilter = delayMs > 0
      ? `adelay=${delayMs}:all=1,apad=pad_dur=${padDurSec.toFixed(3)},atrim=0:${targetLengthSec.toFixed(3)}`
      : `apad=pad_dur=${Math.max(0, targetLengthSec - rawDurationSec).toFixed(3)},atrim=0:${targetLengthSec.toFixed(3)}`;
    const trim = await runLocalProcessCapture({
      command: 'ffmpeg',
      args: [
        '-hide_banner',
        '-ss',
        rawStart.toFixed(3),
        '-t',
        rawDurationSec.toFixed(3),
        '-i',
        sourcePath,
        '-af',
        audioFilter,
        '-vn',
        '-c:a',
        'aac',
        '-b:a',
        '192k',
        '-y',
        outputPath
      ],
      timeoutMs: 180_000
    });
    if (trim.code !== 0 || !fs.existsSync(outputPath)) {
      throw new Error(`Failed to create segment ${i + 1}: ${String(trim.stderr || trim.stdout || '').trim() || 'ffmpeg error'}`);
    }
    segments.push({
      id: `seg-${i + 1}`,
      index: i + 1,
      path: outputPath,
      startSec: Number(rawStart.toFixed(3)),
      endSec: Number(rawEnd.toFixed(3)),
      rawDurationSec: Number(rawDurationSec.toFixed(3)),
      videoLengthSec: targetLengthSec,
      leadingSilenceSec: normalizedLeadingSilenceSec
    });
  }
  return {
    sourcePath,
    totalDurationSec: Number(selectedDurationSec.toFixed(3)),
    sourceDurationSec: Number(totalDurationSec.toFixed(3)),
    trimStartSec: Number(normalizedTrimStartSec.toFixed(3)),
    trimEndSec: Number(normalizedTrimEndSec.toFixed(3)),
    silenceCount: silences.length,
    segments
  };
};

const cloneJsonSafe = (value = null) => {
  if (value == null) return value;
  try {
    return JSON.parse(JSON.stringify(value));
  } catch (_err) {
    return null;
  }
};

const normalizeComfyWorkflowPrompt = (value = null) => {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error('Workflow JSON must be an API-format object keyed by node IDs.');
  }
  if (Array.isArray(value?.nodes) && value?.last_node_id) {
    throw new Error('Workflow JSON is UI format. Export it with "Save (API Format)" in ComfyUI.');
  }
  const keys = Object.keys(value || {});
  if (!keys.length) throw new Error('Workflow JSON is empty.');
  const firstNode = value[keys[0]];
  if (!firstNode || typeof firstNode !== 'object' || !firstNode.class_type) {
    throw new Error('Workflow JSON does not look like Comfy API format.');
  }
  return value;
};

const loadComfyWorkflowTemplateFromFile = (filePath = '') => {
  const target = path.resolve(expandHomePath(String(filePath || '').trim()));
  if (!target || !fs.existsSync(target)) {
    throw new Error(`Workflow file not found: ${filePath || target}`);
  }
  let parsed = null;
  try {
    const raw = fs.readFileSync(target, 'utf8');
    parsed = JSON.parse(raw);
  } catch (err) {
    throw new Error(`Workflow file is invalid JSON: ${String(err?.message || '').trim() || target}`);
  }
  const template = normalizeComfyWorkflowPrompt(parsed);
  return {
    template,
    source: 'file',
    name: path.basename(target),
    path: target
  };
};

const getComfyWorkflowStorageFiles = (target = 'video') => {
  const clean = String(target || '').trim().toLowerCase();
  if (clean === 'image') {
    return {
      apiFile: RUNPOD_COMFY_IMAGE_WORKFLOW_FILE,
      editableFile: RUNPOD_COMFY_IMAGE_EDITABLE_WORKFLOW_FILE,
      defaultApiName: 'boreal_qwen_image_workflow_api.json',
      defaultEditableName: 'boreal_qwen_image_workflow.json'
    };
  }
  return {
    apiFile: RUNPOD_COMFY_WORKFLOW_FILE,
    editableFile: RUNPOD_COMFY_EDITABLE_WORKFLOW_FILE,
    defaultApiName: 'runpod_comfy_workflow_api_v1.json',
    defaultEditableName: 'editable_workflow.json'
  };
};

const loadPersistedComfyWorkflowTemplate = (target = 'video') => {
  const files = getComfyWorkflowStorageFiles(target);
  if (!fs.existsSync(files.apiFile)) return null;
  let parsed = null;
  try {
    const raw = fs.readFileSync(files.apiFile, 'utf8');
    parsed = JSON.parse(raw);
  } catch (_err) {
    return null;
  }
  const template = normalizeComfyWorkflowPrompt(parsed?.workflowTemplate || parsed);
  return {
    template,
    source: 'persisted',
    name: String(parsed?.workflowName || files.defaultApiName).trim() || files.defaultApiName,
    path: files.apiFile
  };
};

const persistComfyWorkflowTemplate = ({ workflowTemplate = null, workflowName = '', target = 'video' } = {}) => {
  const files = getComfyWorkflowStorageFiles(target);
  const template = normalizeComfyWorkflowPrompt(cloneJsonSafe(workflowTemplate));
  const cleanName = String(workflowName || '').trim() || files.defaultApiName;
  const payload = {
    workflowName: cleanName,
    workflowTemplate: template,
    updatedAt: Date.now()
  };
  fs.writeFileSync(files.apiFile, JSON.stringify(payload, null, 2), 'utf8');
  return {
    template,
    source: 'persisted',
    name: cleanName,
    path: files.apiFile
  };
};

const looksLikeComfyUiWorkflow = (value = null) =>
  !!(
    value &&
    typeof value === 'object' &&
    !Array.isArray(value) &&
    Array.isArray(value.nodes) &&
    (Array.isArray(value.links) || value.version != null || value.extra != null)
  );

const loadComfyEditableWorkflowSnapshot = (target = 'video') => {
  const files = getComfyWorkflowStorageFiles(target);
  if (!fs.existsSync(files.editableFile)) return null;
  try {
    const parsed = JSON.parse(fs.readFileSync(files.editableFile, 'utf8'));
    const workflow = parsed?.workflow && typeof parsed.workflow === 'object' ? parsed.workflow : parsed;
    if (!looksLikeComfyUiWorkflow(workflow)) return null;
    return {
      workflow,
      name: String(parsed?.workflowName || files.defaultEditableName).trim() || files.defaultEditableName,
      path: files.editableFile,
      updatedAt: Number(parsed?.updatedAt || 0) || 0
    };
  } catch (_err) {
    return null;
  }
};

const persistComfyEditableWorkflowSnapshot = ({ workflow = null, workflowName = '', target = 'video' } = {}) => {
  const files = getComfyWorkflowStorageFiles(target);
  if (!looksLikeComfyUiWorkflow(workflow)) {
    throw new Error('Comfy editor did not return a valid visual workflow graph.');
  }
  const cleanName = String(workflowName || files.defaultEditableName).trim() || files.defaultEditableName;
  const payload = {
    workflowName: cleanName,
    workflow,
    updatedAt: Date.now()
  };
  fs.writeFileSync(files.editableFile, JSON.stringify(payload, null, 2), 'utf8');
  return {
    workflow,
    name: cleanName,
    path: files.editableFile
  };
};

const discoverComfyWorkflowTemplateFromDownloads = () => {
  const downloadsDir = path.join(os.homedir(), 'Downloads');
  if (!fs.existsSync(downloadsDir)) return null;
  const entries = fs
    .readdirSync(downloadsDir, { withFileTypes: true })
    .filter((entry) => entry?.isFile?.() && /\.json$/i.test(String(entry.name || '').trim()))
    .map((entry) => {
      const filePath = path.join(downloadsDir, entry.name);
      const stat = fs.statSync(filePath);
      return {
        name: String(entry.name || '').trim(),
        path: filePath,
        mtimeMs: Number(stat?.mtimeMs || 0) || 0,
        size: Number(stat?.size || 0) || 0
      };
    })
    .filter((entry) => entry.size > 0 && entry.size <= 8 * 1024 * 1024)
    .sort((a, b) => b.mtimeMs - a.mtimeMs)
    .slice(0, 24);

  for (const entry of entries) {
    try {
      const loaded = loadComfyWorkflowTemplateFromFile(entry.path);
      if (loaded?.template) {
        return {
          ...loaded,
          source: 'downloads-auto'
        };
      }
    } catch (_err) {}
  }
  return null;
};

const resolveComfyWorkflowTemplate = ({
  workflowTemplate = null,
  workflowName = '',
  workflowPath = ''
} = {}) => {
  if (workflowTemplate && typeof workflowTemplate === 'object') {
    try {
      return persistComfyWorkflowTemplate({ workflowTemplate, workflowName });
    } catch (err) {
      const msg = String(err?.message || '').trim();
      throw new Error(msg || 'Provided workflow template is invalid.');
    }
  }
  const explicitPath = String(workflowPath || '').trim();
  if (explicitPath) {
    return loadComfyWorkflowTemplateFromFile(explicitPath);
  }
  const envPath = String(process.env.COMFY_WORKFLOW_API_PATH || '').trim();
  if (envPath) {
    try {
      return loadComfyWorkflowTemplateFromFile(envPath);
    } catch (_err) {}
  }
  try {
    const persisted = loadPersistedComfyWorkflowTemplate();
    if (persisted?.template) return persisted;
  } catch (_err) {}
  try {
    const discovered = discoverComfyWorkflowTemplateFromDownloads();
    if (discovered?.template) {
      const persisted = persistComfyWorkflowTemplate({
        workflowTemplate: discovered.template,
        workflowName: discovered.name
      });
      return {
        ...persisted,
        source: discovered.source || 'downloads-auto'
      };
    }
  } catch (_err) {}
  throw new Error(
    'No Comfy API workflow template is configured. Set COMFY_WORKFLOW_API_PATH or save one via the app workflow profile, then retry.'
  );
};

const findWorkflowNodeId = (workflow = {}, { classType = '', titleIncludes = '' } = {}) => {
  const cleanClass = String(classType || '').trim().toLowerCase();
  const cleanTitle = String(titleIncludes || '').trim().toLowerCase();
  const entries = Object.entries(workflow || {});
  for (const [nodeId, node] of entries) {
    const nodeClass = String(node?.class_type || '').trim().toLowerCase();
    const nodeTitle = String(node?._meta?.title || '').trim().toLowerCase();
    if (cleanClass && nodeClass !== cleanClass) continue;
    if (cleanTitle && !nodeTitle.includes(cleanTitle)) continue;
    return nodeId;
  }
  return '';
};

const setWorkflowNodeInputValue = (workflow = {}, nodeId = '', key = '', value = null) => {
  if (!workflow || typeof workflow !== 'object') return false;
  const node = workflow[nodeId];
  if (!node || typeof node !== 'object') return false;
  if (!node.inputs || typeof node.inputs !== 'object') node.inputs = {};
  node.inputs[String(key || '').trim()] = value;
  return true;
};

const normalizeComfyLengthSeconds = (lengthSeconds = 7) =>
  Math.max(1, Math.min(3600, Math.round(Number(lengthSeconds || 7) || 7)));

const patchWorkflowLengthTargets = (workflow = {}, lengthSeconds = 10) => {
  const lenSec = normalizeComfyLengthSeconds(lengthSeconds);
  const patched = [];
  let hasVideoLength = false;
  let hasLengthInSeconds = false;
  let hasTrimAudioVideoLength = false;
  let hasStage1SamplerLengthInSeconds = false;
  let hasVideoLengthAlias = false;
  let hasLengthInSecondsAlias = false;
  let usedFallbackKeyMatch = false;
  const matchedNodes = [];
  const entries = Object.entries(workflow || {});
  const canonicalKeys = new Set([
    'length_in_seconds',
    'video_length',
    'seconds',
    'duration_seconds',
    'duration'
  ]);
  for (const [nodeId, node] of entries) {
    const title = String(node?._meta?.title || '').trim().toLowerCase();
    const classType = String(node?.class_type || '').trim();
    const inputs = node?.inputs && typeof node.inputs === 'object' ? node.inputs : null;
    if (!inputs) continue;
    const inputKeys = Object.keys(inputs || {});
    for (const key of inputKeys) {
      const cleanKey = String(key || '').trim().toLowerCase();
      const byKey = canonicalKeys.has(cleanKey);
      const byTrimAudio =
        /trim\s*audio/i.test(title) &&
        (cleanKey === 'video_length' || cleanKey === 'length_in_seconds' || cleanKey === 'seconds' || cleanKey === 'duration');
      const byLengthControl =
        /length\s*in\s*seconds/i.test(title) &&
        (cleanKey === 'value' || cleanKey === 'length_in_seconds' || cleanKey === 'seconds');
      if (!byKey && !byTrimAudio && !byLengthControl) continue;
      setWorkflowNodeInputValue(workflow, nodeId, key, lenSec);
      if (cleanKey === 'video_length') hasVideoLength = true;
      if (cleanKey === 'length_in_seconds') hasLengthInSeconds = true;
      if (cleanKey === 'duration' || cleanKey === 'duration_seconds' || cleanKey === 'seconds') hasVideoLengthAlias = true;
      if (cleanKey === 'value') hasLengthInSecondsAlias = true;
      if (/trim\s*audio/i.test(title) && cleanKey === 'video_length') hasTrimAudioVideoLength = true;
      if (/stage\s*1\s*sampler/i.test(title) && cleanKey === 'length_in_seconds') hasStage1SamplerLengthInSeconds = true;
      if (byKey && !byTrimAudio && !byLengthControl) usedFallbackKeyMatch = true;
      patched.push({
        nodeId: String(nodeId || '').trim(),
        classType,
        title: String(node?._meta?.title || '').trim(),
        key: String(key || '').trim(),
        value: lenSec
      });
      matchedNodes.push({
        nodeId: String(nodeId || '').trim(),
        classType,
        title: String(node?._meta?.title || '').trim(),
        key: String(key || '').trim()
      });
    }
  }
  const strictLengthTargetsSatisfied = hasTrimAudioVideoLength && hasStage1SamplerLengthInSeconds;
  const relaxedLengthTargetsSatisfied =
    (hasVideoLength || hasVideoLengthAlias) &&
    (hasLengthInSeconds || hasLengthInSecondsAlias);
  const verificationMode = strictLengthTargetsSatisfied
    ? 'strict-title-and-key'
    : relaxedLengthTargetsSatisfied
    ? 'relaxed-key-match'
    : 'missing-required-keys';
  return {
    lenSec,
    patched,
    flags: {
      hasVideoLength,
      hasLengthInSeconds,
      hasTrimAudioVideoLength,
      hasStage1SamplerLengthInSeconds,
      hasVideoLengthAlias,
      hasLengthInSecondsAlias,
      strictLengthTargetsSatisfied,
      relaxedLengthTargetsSatisfied,
      verificationMode,
      usedFallbackKeyMatch,
      matchedNodes,
      sameValueApplied: true
    }
  };
};

const findWorkflowStage1SeedTargets = (workflow = {}, allowedKeys = ['seed']) => {
  const keys = Array.isArray(allowedKeys) && allowedKeys.length ? allowedKeys : ['seed'];
  const preferred = [];
  const fallback = [];
  for (const [nodeId, node] of Object.entries(workflow || {})) {
    const title = String(node?._meta?.title || '').trim();
    const titleLc = title.toLowerCase();
    const classType = String(node?.class_type || '').trim();
    const classLc = classType.toLowerCase();
    const inputs = node?.inputs && typeof node.inputs === 'object' ? node.inputs : null;
    if (!inputs) continue;
    for (const key of keys) {
      const inputKey = String(key || '').trim();
      if (!inputKey || !Object.prototype.hasOwnProperty.call(inputs, inputKey)) continue;
      const candidate = {
        nodeId: String(nodeId || '').trim(),
        title,
        classType,
        key: inputKey,
        value: inputs[inputKey]
      };
      if (/stage\s*1\s*(seed|sampler)/i.test(titleLc)) preferred.push(candidate);
      else if (/randomnoise|sampler|ksampler/.test(classLc) || /seed|sampler/.test(titleLc)) fallback.push(candidate);
    }
  }
  return preferred.length ? preferred : fallback;
};

const normalizeWorkflowSeedValue = (seedValue = '') => {
  const raw = String(seedValue ?? '').trim();
  if (!raw) return '';
  if (!/^\d+$/.test(raw)) throw new Error('Stage 1 seed must be an unsigned integer.');
  try {
    const n = BigInt(raw);
    if (n < 0n) throw new Error('Stage 1 seed must be non-negative.');
    const max = BigInt(Number.MAX_SAFE_INTEGER);
    return (n > max ? max : n).toString();
  } catch (_err) {
    throw new Error('Stage 1 seed is invalid.');
  }
};

const coerceWorkflowSeedForInput = (seed = '', previousValue = null) => {
  const normalized = normalizeWorkflowSeedValue(seed);
  if (!normalized) return '';
  if (typeof previousValue === 'number') {
    const numeric = Number(normalized);
    return Number.isFinite(numeric) ? numeric : Number.MAX_SAFE_INTEGER;
  }
  return normalized;
};

const patchWorkflowStage1SeedControl = (workflow = {}, controlAfterGenerate = 'random') => {
  const control = String(controlAfterGenerate || '').trim().toLowerCase() === 'fixed' ? 'fixed' : 'random';
  const targets = findWorkflowStage1SeedTargets(workflow, ['control_after_generate']);
  if (!targets.length) {
    return {
      patched: false,
      controlAfterGenerate: control,
      nodeId: '',
      title: '',
      classType: '',
      patches: []
    };
  }
  for (const target of targets) {
    setWorkflowNodeInputValue(workflow, target.nodeId, target.key, control);
  }
  return {
    patched: true,
    controlAfterGenerate: control,
    nodeId: targets[0]?.nodeId || '',
    title: targets[0]?.title || '',
    classType: targets[0]?.classType || '',
    patches: targets.map((target) => ({
      nodeId: target.nodeId,
      title: target.title,
      classType: target.classType,
      key: target.key,
      value: control
    }))
  };
};

const patchWorkflowStage1Seed = (workflow = {}, seedValue = '') => {
  let normalized = normalizeWorkflowSeedValue(seedValue);
  const targets = findWorkflowStage1SeedTargets(workflow, ['seed', 'noise_seed']);
  if (!normalized && targets.length) normalized = normalizeWorkflowSeedValue(targets[0]?.value);
  if (!normalized) {
    return {
      patched: false,
      seed: '',
      nodeId: '',
      title: '',
      classType: '',
      key: '',
      patches: []
    };
  }
  if (!targets.length) {
    return {
      patched: false,
      seed: normalized,
      nodeId: '',
      title: '',
      classType: '',
      key: '',
      patches: []
    };
  }
  const patches = [];
  for (const target of targets) {
    const value = coerceWorkflowSeedForInput(normalized, target.value);
    setWorkflowNodeInputValue(workflow, target.nodeId, target.key, value);
    patches.push({
      nodeId: target.nodeId,
      title: target.title,
      classType: target.classType,
      key: target.key,
      value
    });
  }
  return {
    patched: true,
    seed: normalized,
    nodeId: targets[0]?.nodeId || '',
    title: targets[0]?.title || '',
    classType: targets[0]?.classType || '',
    key: targets[0]?.key || '',
    patches
  };
};

const createRandomStage1Seed = () => {
  try {
    return crypto.randomBytes(6).readUIntBE(0, 6).toString();
  } catch (_err) {
    return String(Math.floor(Math.random() * Number.MAX_SAFE_INTEGER));
  }
};

const patchComfyWorkflowInputs = ({
  workflowTemplate = null,
  promptText = '',
  audioFileName = '',
  imageFileName = '',
  lengthSeconds = 10,
  stage1SeedControl = 'random',
  stage1Seed = ''
} = {}) => {
  const template = normalizeComfyWorkflowPrompt(cloneJsonSafe(workflowTemplate));
  const audioNodeId =
    findWorkflowNodeId(template, { classType: 'LoadAudio', titleIncludes: 'load audio' }) ||
    findWorkflowNodeId(template, { classType: 'LoadAudio' });
  const imageNodeId =
    findWorkflowNodeId(template, { classType: 'LoadImage', titleIncludes: 'first frame' }) ||
    findWorkflowNodeId(template, { classType: 'LoadImage' });
  const promptNodeId =
    findWorkflowNodeId(template, { classType: 'CLIPTextEncode', titleIncludes: 'positive prompt' }) ||
    findWorkflowNodeId(template, { classType: 'CLIPTextEncode' });
  const stage2VideoNodeId =
    findWorkflowNodeId(template, { classType: 'VHS_VideoCombine', titleIncludes: 'stage 2 video' }) ||
    findWorkflowNodeId(template, { classType: 'VHS_VideoCombine' });

  if (!audioNodeId) throw new Error('Workflow is missing a LoadAudio node.');
  if (!imageNodeId) throw new Error('Workflow is missing a LoadImage node for first frame.');
  if (!promptNodeId) throw new Error('Workflow is missing a CLIPTextEncode positive prompt node.');

  const textValue = String(promptText || '').trim();
  const audioName = String(audioFileName || '').trim();
  const imageName = String(imageFileName || '').trim();
  const lenSec = normalizeComfyLengthSeconds(lengthSeconds);
  if (!audioName) throw new Error('Audio file name is missing after upload.');
  if (!imageName) throw new Error('Image file name is missing after upload.');

  setWorkflowNodeInputValue(template, audioNodeId, 'audio', audioName);
  setWorkflowNodeInputValue(template, imageNodeId, 'image', imageName);
  setWorkflowNodeInputValue(template, promptNodeId, 'text', textValue);
  const lengthPatch = patchWorkflowLengthTargets(template, lenSec);
  const stage1SeedPatch = patchWorkflowStage1SeedControl(template, stage1SeedControl);
  let stage1SeedValuePatch = patchWorkflowStage1Seed(template, stage1Seed);
  const seedControlMode = String(stage1SeedPatch?.controlAfterGenerate || '').trim().toLowerCase() === 'fixed' ? 'fixed' : 'random';
  if (!String(stage1SeedValuePatch?.seed || '').trim() && seedControlMode === 'random') {
    const randomSeed = createRandomStage1Seed();
    stage1SeedValuePatch = patchWorkflowStage1Seed(template, randomSeed);
  }
  if (!stage1SeedValuePatch?.patched) {
    throw new Error(
      'Workflow is missing a patchable Stage 1 seed input. Expected a Stage 1 Seed/RandomNoise noise_seed or sampler seed input so retries can force a fresh generation.'
    );
  }
  if (!Array.isArray(lengthPatch?.patched) || !lengthPatch.patched.length) {
    throw new Error('Workflow is missing recognizable length controls (expected length_in_seconds/video_length).');
  }
  const strictMatch = !!lengthPatch?.flags?.strictLengthTargetsSatisfied;
  const relaxedMatch = !!lengthPatch?.flags?.relaxedLengthTargetsSatisfied;
  if (!strictMatch && !relaxedMatch) {
    const matchedSummary = Array.isArray(lengthPatch?.flags?.matchedNodes)
      ? lengthPatch.flags.matchedNodes.slice(0, 8).map((n) => `${n.nodeId}:${n.key}`).join(', ')
      : '';
    throw new Error(
      `Workflow must include length controls for both keys: video_length and length_in_seconds. Could not verify both in API workflow JSON.${matchedSummary ? ` Matched keys: ${matchedSummary}.` : ''}`
    );
  }

  return {
    prompt: template,
    patchedNodeIds: {
      audioNodeId,
      imageNodeId,
      promptNodeId,
      stage2VideoNodeId,
      stage1SamplerNodeId: stage1SeedPatch?.nodeId || stage1SeedValuePatch?.nodeId || '',
      stage1SeedNodeId: stage1SeedValuePatch?.nodeId || ''
    },
    patchedLengthTargets: lengthPatch.patched,
    lengthPatchFlags: lengthPatch.flags,
    lengthSeconds: lenSec,
    stage1SeedControl: stage1SeedPatch?.controlAfterGenerate || 'random',
    stage1SeedPatch,
    stage1Seed: stage1SeedValuePatch?.seed || '',
    stage1SeedValuePatch
  };
};

const createRandomComfySeed = () => Math.max(1, Math.floor(Math.random() * Number.MAX_SAFE_INTEGER));

const patchComfyImageWorkflowInputs = ({ workflowTemplate = null, promptText = '', seed = '' } = {}) => {
  const template = normalizeComfyWorkflowPrompt(cloneJsonSafe(workflowTemplate));
  const textValue = String(promptText || '').trim();
  if (!textValue) throw new Error('Image prompt is required.');
  const seedValue = String(seed || createRandomComfySeed()).trim();
  let patchedPrompt = false;
  let patchedSeed = false;
  let promptOnlyLatentPatched = false;
  const emptyLatentNodeId =
    findWorkflowNodeId(template, { classType: 'EmptySD3LatentImage', titleIncludes: 'emptysd3latentimage' }) ||
    findWorkflowNodeId(template, { classType: 'EmptySD3LatentImage' });
  Object.entries(template).forEach(([nodeId, node]) => {
    if (!node || typeof node !== 'object') return;
    const classType = String(node?.class_type || '').trim();
    const title = String(node?._meta?.title || '').trim();
    const inputs = node.inputs && typeof node.inputs === 'object' ? node.inputs : {};
    if (classType === 'CLIPTextEncode' && /positive/i.test(title)) {
      inputs.text = textValue;
      node.inputs = inputs;
      patchedPrompt = true;
    }
    if ((classType === 'KSampler' || /sampler|noise/i.test(classType)) && Object.prototype.hasOwnProperty.call(inputs, 'seed')) {
      inputs.seed = Number(seedValue);
      node.inputs = inputs;
      patchedSeed = true;
    }
    if (Object.prototype.hasOwnProperty.call(inputs, 'noise_seed')) {
      inputs.noise_seed = Number(seedValue);
      node.inputs = inputs;
      patchedSeed = true;
    }
    if (
      emptyLatentNodeId &&
      classType === 'KSampler' &&
      Array.isArray(inputs.latent_image) &&
      inputs.latent_image.length >= 2
    ) {
      const upstreamNodeId = String(inputs.latent_image[0] || '').trim();
      const upstreamNode = template?.[upstreamNodeId];
      const upstreamClass = String(upstreamNode?.class_type || '').trim();
      const upstreamInputs = upstreamNode?.inputs && typeof upstreamNode.inputs === 'object' ? upstreamNode.inputs : {};
      const pixelsRef = Array.isArray(upstreamInputs.pixels) ? upstreamInputs.pixels : [];
      const pixelsNodeId = String(pixelsRef[0] || '').trim();
      const pixelsNode = template?.[pixelsNodeId];
      const pixelsClass = String(pixelsNode?.class_type || '').trim();
      if (upstreamClass === 'VAEEncode' && pixelsClass === 'LoadImage') {
        inputs.latent_image = [emptyLatentNodeId, 0];
        node.inputs = inputs;
        promptOnlyLatentPatched = true;
      }
    }
    if (classType === 'SaveImage' && Object.prototype.hasOwnProperty.call(inputs, 'filename_prefix')) {
      inputs.filename_prefix = 'boreal_qwen';
      node.inputs = inputs;
    }
    if (classType === 'CLIPTextEncode' && !patchedPrompt && Object.prototype.hasOwnProperty.call(inputs, 'text') && !/negative/i.test(title)) {
      inputs.text = textValue;
      node.inputs = inputs;
      patchedPrompt = true;
    }
  });
  if (!patchedPrompt) throw new Error('Image workflow is missing a patchable positive prompt node.');
  return {
    prompt: template,
    promptText: textValue,
    seed: seedValue,
    patchedSeed,
    promptOnlyLatentPatched,
    emptyLatentNodeId: String(emptyLatentNodeId || '').trim()
  };
};

const COMFY_MODEL_INPUT_DIRS = {
  ckpt_name: ['checkpoints'],
  checkpoint_name: ['checkpoints'],
  unet_name: ['unet', 'diffusion_models'],
  diffusion_model_name: ['diffusion_models', 'unet'],
  model_name: ['checkpoints', 'diffusion_models', 'unet'],
  vae_name: ['vae'],
  clip_name: ['clip', 'text_encoders'],
  clip_l_name: ['clip', 'text_encoders'],
  clip_g_name: ['clip', 'text_encoders'],
  t5xxl_name: ['clip', 'text_encoders'],
  text_encoder_name: ['text_encoders', 'clip'],
  lora_name: ['loras'],
  lora: ['loras'],
  control_net_name: ['controlnet'],
  controlnet_name: ['controlnet'],
  clip_vision_name: ['clip_vision'],
  style_model_name: ['style_models'],
  upscale_model: ['upscale_models'],
  upscale_model_name: ['upscale_models'],
  gligen_name: ['gligen'],
  hypernetwork_name: ['hypernetworks'],
  embedding_name: ['embeddings'],
  photomaker_model_name: ['photomaker'],
  instantid_file: ['insightface', 'controlnet'],
  bbox_detector: ['ultralytics', 'bbox'],
  segm_detector: ['ultralytics', 'segm'],
  sam_model_name: ['sams'],
  grounding_dino_model: ['grounding-dino'],
  facerestore_model: ['facerestore_models'],
  facerestore_model_name: ['facerestore_models']
};

const COMFY_MODEL_URL_KEYS = new Set([
  'url',
  'model_url',
  'download_url',
  'ckpt_url',
  'checkpoint_url',
  'lora_url',
  'vae_url',
  'unet_url',
  'diffusion_model_url',
  'clip_url',
  'controlnet_url',
  'source_url'
]);

const isComfyModelFileName = (value = '') =>
  /\.(safetensors|ckpt|pt|pth|bin|gguf|onnx|engine|pkl)$/i.test(String(value || '').trim());

const normalizeComfyDownloadUrl = (value = '') => {
  const raw = String(value || '').trim();
  if (!/^https?:\/\//i.test(raw)) return '';
  try {
    const parsed = new URL(raw);
    if (/huggingface\.co$/i.test(parsed.hostname) || /\.huggingface\.co$/i.test(parsed.hostname)) {
      parsed.pathname = parsed.pathname.replace('/blob/', '/resolve/');
    }
    return parsed.toString();
  } catch (_err) {
    return raw;
  }
};

const COMFY_KNOWN_MODEL_URLS = {
  'qwen_image_fp8_e4m3fn.safetensors': 'https://huggingface.co/Comfy-Org/Qwen-Image_ComfyUI/resolve/main/split_files/diffusion_models/qwen_image_fp8_e4m3fn.safetensors',
  'qwen_2.5_vl_7b_fp8_scaled.safetensors': 'https://huggingface.co/Comfy-Org/Qwen-Image_ComfyUI/resolve/main/split_files/text_encoders/qwen_2.5_vl_7b_fp8_scaled.safetensors',
  'qwen_image_vae.safetensors': 'https://huggingface.co/Comfy-Org/Qwen-Image_ComfyUI/resolve/main/split_files/vae/qwen_image_vae.safetensors',
  'qwen-boreal-general-discrete-low-rank.safetensors': 'https://huggingface.co/kudzueye/boreal-qwen-image/resolve/main/qwen-boreal-general-discrete-low-rank.safetensors',
  'qwen-boreal-small-discrete-low-rank.safetensors': 'https://huggingface.co/kudzueye/boreal-qwen-image/resolve/main/qwen-boreal-small-discrete-low-rank.safetensors',
  'qwen-boreal-portraits-portraits-high-rank.safetensors': 'https://huggingface.co/kudzueye/boreal-qwen-image/resolve/main/qwen-boreal-portraits-portraits-high-rank.safetensors'
};

const collectComfyWorkflowAssetReferences = (workflowTemplate = null) => {
  const workflow = normalizeComfyWorkflowPrompt(cloneJsonSafe(workflowTemplate));
  const nodeClassTypes = new Set();
  const modelRefs = [];
  const seenModels = new Set();
  for (const [nodeId, node] of Object.entries(workflow || {})) {
    const classType = String(node?.class_type || '').trim();
    if (classType) nodeClassTypes.add(classType);
    const title = String(node?._meta?.title || '').trim();
    const inputs = node?.inputs && typeof node.inputs === 'object' ? node.inputs : {};
    const urlByStem = new Map();
    for (const [key, value] of Object.entries(inputs || {})) {
      const cleanKey = String(key || '').trim().toLowerCase();
      const url = normalizeComfyDownloadUrl(value);
      if (!url) continue;
      urlByStem.set(cleanKey.replace(/_?url$/i, '').replace(/_?download$/i, ''), url);
      urlByStem.set('', url);
    }
    for (const [key, value] of Object.entries(inputs || {})) {
      const cleanKey = String(key || '').trim().toLowerCase();
      const stringValue = String(value || '').trim();
      if (!stringValue || /^https?:\/\//i.test(stringValue)) continue;
      const dirs = COMFY_MODEL_INPUT_DIRS[cleanKey] || [];
      const looksLikeModel = dirs.length > 0 || isComfyModelFileName(stringValue);
      if (!looksLikeModel) continue;
      const safeName = stringValue.replace(/\\/g, '/').replace(/^\/+/g, '');
      if (!safeName || safeName === 'undefined' || safeName === 'none') continue;
      const stem = cleanKey.replace(/_?name$/i, '').replace(/_?file$/i, '');
      const sourceUrl =
        urlByStem.get(stem) ||
        urlByStem.get(cleanKey) ||
        urlByStem.get(`${stem}_model`) ||
        urlByStem.get('') ||
        COMFY_KNOWN_MODEL_URLS[String(path.basename(safeName || '')).trim().toLowerCase()] ||
        '';
      const keyId = `${safeName.toLowerCase()}::${(dirs[0] || 'models').toLowerCase()}`;
      if (seenModels.has(keyId)) continue;
      seenModels.add(keyId);
      modelRefs.push({
        nodeId: String(nodeId || '').trim(),
        classType,
        title,
        inputKey: String(key || '').trim(),
        name: safeName,
        dirs: dirs.length ? dirs : ['checkpoints', 'loras', 'vae', 'diffusion_models', 'unet', 'clip', 'text_encoders', 'controlnet'],
        url: sourceUrl || ''
      });
    }
  }
  return {
    nodeClassTypes: [...nodeClassTypes].sort((a, b) => a.localeCompare(b)),
    modelRefs
  };
};

const runComfyAssetSshCommand = async ({ apiKey = '', sshKeyPath = '', command = '', timeoutMs = 60_000 } = {}) => {
  const env = getRunpodComfyEnv({ apiKey, sshKeyPath });
  const state = loadRunpodComfyState();
  const podId = String(state.podId || env.podId || '').trim();
  if (!env.apiKey) throw new Error('RUNPOD_API_KEY is missing.');
  if (!podId) throw new Error('No Comfy pod is selected.');
  const pod = await findPodSnapshotById(env.apiKey, podId);
  if (!pod) throw new Error(`Pod ${podId} was not found.`);
  const sshPod = (await hydratePodForSsh(env.apiKey, pod)) || pod;
  try {
    return {
      mode: 'tcp',
      podId,
      ...(await runSshExposedTcpCommand({
        pod: sshPod,
        sshKeyPath: env.sshKeyPath,
        command,
        timeoutMs
      }))
    };
  } catch (tcpErr) {
    const keyPath = path.resolve(expandHomePath(String(env.sshKeyPath || '').trim() || '~/.ssh/id_ed25519'));
    try {
      return {
        mode: 'proxy',
        podId,
        ...(await runSshViaRunpodProxyCommand({
          pod: sshPod,
          keyPath,
          command,
          timeoutMs: Math.max(timeoutMs, 70_000)
        }))
      };
    } catch (_proxyErr) {
      throw tcpErr;
    }
  }
};

const buildComfyAssetRemoteCommand = ({ modelRefs = [], missingNodeTypes = [], autoDownload = true } = {}) => {
  const payload = Buffer.from(
    JSON.stringify({
      modelRefs: Array.isArray(modelRefs) ? modelRefs : [],
      missingNodeTypes: Array.isArray(missingNodeTypes) ? missingNodeTypes : [],
      autoDownload: !!autoDownload
    }),
    'utf8'
  ).toString('base64');
  return `
set -e
export COMFY_ASSET_PAYLOAD_B64=${quoteShellArg(payload)}
/workspace/venvs/comfyui/bin/python - <<'PY'
import base64, json, os, re, subprocess, sys, urllib.request
from pathlib import Path

payload = json.loads(base64.b64decode(os.environ.get("COMFY_ASSET_PAYLOAD_B64", "")).decode("utf-8"))
root = Path("/workspace/ComfyUI")
models_root = root / "models"
custom_root = root / "custom_nodes"
auto_download = bool(payload.get("autoDownload"))
result = {
  "checkedModels": [],
  "missingModels": [],
  "downloadedModels": [],
  "downloadErrors": [],
  "missingNodes": payload.get("missingNodeTypes") or [],
  "installedNodes": [],
  "nodeInstallErrors": [],
  "restartRequired": False
}

def safe_rel(name):
  cleaned = str(name or "").replace("\\\\", "/").lstrip("/")
  parts = [p for p in cleaned.split("/") if p not in ("", ".", "..")]
  return "/".join(parts)

def model_exists(name, dirs):
  rel = safe_rel(name)
  if not rel:
    return ""
  for d in dirs or []:
    base = models_root / safe_rel(d)
    candidates = [base / rel, base / Path(rel).name]
    for candidate in candidates:
      if candidate.exists():
        return str(candidate)
  return ""

def download_file(url, dest):
  dest.parent.mkdir(parents=True, exist_ok=True)
  tmp = dest.with_suffix(dest.suffix + ".part")
  req = urllib.request.Request(url, headers={"User-Agent": "ContentStudio-ComfyAssetInstaller/1.0"})
  with urllib.request.urlopen(req, timeout=120) as response, open(tmp, "wb") as out:
    while True:
      chunk = response.read(1024 * 1024)
      if not chunk:
        break
      out.write(chunk)
  tmp.replace(dest)

for ref in payload.get("modelRefs") or []:
  name = safe_rel(ref.get("name"))
  dirs = [safe_rel(d) for d in (ref.get("dirs") or []) if safe_rel(d)]
  if not dirs:
    dirs = ["checkpoints"]
  found = model_exists(name, dirs)
  row = dict(ref)
  row["foundPath"] = found
  result["checkedModels"].append(row)
  if found:
    continue
  url = str(ref.get("url") or "").strip()
  missing = dict(ref)
  missing["reason"] = "missing-file"
  result["missingModels"].append(missing)
  if not auto_download or not url.startswith(("http://", "https://")):
    continue
  dest = models_root / dirs[0] / safe_rel(name)
  try:
    download_file(url, dest)
    result["downloadedModels"].append({**ref, "path": str(dest)})
  except Exception as exc:
    result["downloadErrors"].append({**ref, "error": str(exc)})

def load_json(path):
  try:
    return json.loads(Path(path).read_text(encoding="utf-8", errors="ignore"))
  except Exception:
    return None

def walk(value):
  if isinstance(value, dict):
    yield value
    for child in value.values():
      yield from walk(child)
  elif isinstance(value, list):
    for child in value:
      yield from walk(child)

def github_url_from_entry(entry):
  text = json.dumps(entry)
  urls = re.findall(r"https://github\\.com/[^\\s\\\"'<>]+", text)
  for url in urls:
    return url.rstrip("/,;)")
  return ""

def find_node_repo(node_type):
  cache_roots = [
    root / "user" / "__manager" / "cache",
    custom_root / "ComfyUI-Manager",
    custom_root / "comfyui-manager",
  ]
  for cache_root in cache_roots:
    if not cache_root.exists():
      continue
    for json_path in cache_root.rglob("*.json"):
      data = load_json(json_path)
      if data is None:
        continue
      for entry in walk(data):
        haystack = json.dumps(entry)
        if node_type not in haystack:
          continue
        url = github_url_from_entry(entry)
        if url:
          return url
  return ""

def repo_dir_name(url):
  clean = url.split("#", 1)[0].split("?", 1)[0].rstrip("/")
  name = clean.rsplit("/", 1)[-1]
  return re.sub(r"[^A-Za-z0-9_.-]+", "-", name.replace(".git", "")) or "custom-node"

for node_type in payload.get("missingNodeTypes") or []:
  node_type = str(node_type or "").strip()
  if not node_type or not auto_download:
    continue
  try:
    repo = find_node_repo(node_type)
    if not repo:
      result["nodeInstallErrors"].append({"nodeType": node_type, "error": "No ComfyUI-Manager registry match found."})
      continue
    target = custom_root / repo_dir_name(repo)
    if not target.exists():
      subprocess.check_call(["git", "clone", "--depth", "1", repo, str(target)], cwd=str(custom_root))
    req = target / "requirements.txt"
    if req.exists():
      subprocess.check_call([sys.executable, "-m", "pip", "install", "-r", str(req)])
    result["installedNodes"].append({"nodeType": node_type, "repo": repo, "path": str(target)})
    result["restartRequired"] = True
  except Exception as exc:
    result["nodeInstallErrors"].append({"nodeType": node_type, "error": str(exc)})

print("__COMFY_ASSET_RESULT__" + json.dumps(result, ensure_ascii=True))
PY
`.trim();
};

const parseComfyAssetRemoteResult = (stdout = '') => {
  const line = String(stdout || '')
    .split(/\r?\n/)
    .reverse()
    .find((entry) => String(entry || '').startsWith('__COMFY_ASSET_RESULT__'));
  if (!line) throw new Error('Remote asset check did not return a result payload.');
  return JSON.parse(line.replace('__COMFY_ASSET_RESULT__', '').trim());
};

const ensureComfyWorkflowAssets = async ({
  proxyUrl = '',
  workflowTemplate = null,
  workflowName = '',
  workflowPath = '',
  target = 'video',
  apiKey = '',
  sshKeyPath = '',
  autoDownload = true
} = {}) => {
  const workflowResolution = workflowTemplate
    ? { template: normalizeComfyWorkflowPrompt(cloneJsonSafe(workflowTemplate)), name: workflowName || 'workflow_api.json', source: 'payload' }
    : workflowPath
    ? loadComfyWorkflowTemplateFromFile(workflowPath)
    : loadPersistedComfyWorkflowTemplate(target);
  if (!workflowResolution?.template) throw new Error('No workflow template is available for asset validation.');
  const proxy = sanitizeComfyProxyUrl(proxyUrl || loadRunpodComfyState().proxyUrl || '');
  if (!proxy) throw new Error('Comfy proxy URL is unavailable. Connect ComfyUI first.');

  const refs = collectComfyWorkflowAssetReferences(workflowResolution.template);
  const objectInfo = await comfyApiRequest({ proxyUrl: proxy, endpoint: '/object_info', method: 'GET', timeoutMs: 30_000 });
  const knownNodeTypes =
    objectInfo.ok && objectInfo.json && typeof objectInfo.json === 'object'
      ? new Set(Object.keys(objectInfo.json || {}).map((key) => String(key || '').trim()).filter(Boolean))
      : new Set();
  const missingNodeTypes = refs.nodeClassTypes.filter((classType) => classType && knownNodeTypes.size && !knownNodeTypes.has(classType));
  const command = buildComfyAssetRemoteCommand({
    modelRefs: refs.modelRefs,
    missingNodeTypes,
    autoDownload
  });
  const remote = await runComfyAssetSshCommand({
    apiKey,
    sshKeyPath,
    command,
    timeoutMs: 15 * 60_000
  });
  const remoteResult = parseComfyAssetRemoteResult(remote?.stdout || '');
  const unresolvedModels = (Array.isArray(remoteResult?.missingModels) ? remoteResult.missingModels : []).filter((entry) => {
    const name = String(entry?.name || '').trim();
    const downloaded = (remoteResult.downloadedModels || []).some((item) => String(item?.name || '').trim() === name);
    return !downloaded;
  });
  const unresolvedNodes = missingNodeTypes.filter((nodeType) => {
    const installed = (remoteResult.installedNodes || []).some((entry) => String(entry?.nodeType || '').trim() === nodeType);
    return !installed;
  });
  return {
    success: true,
    workflowName: String(workflowResolution?.name || workflowName || '').trim(),
    nodeTypes: refs.nodeClassTypes,
    checkedModels: Array.isArray(remoteResult?.checkedModels) ? remoteResult.checkedModels : [],
    missingNodes: missingNodeTypes,
    installedNodes: Array.isArray(remoteResult?.installedNodes) ? remoteResult.installedNodes : [],
    nodeInstallErrors: Array.isArray(remoteResult?.nodeInstallErrors) ? remoteResult.nodeInstallErrors : [],
    missingModels: Array.isArray(remoteResult?.missingModels) ? remoteResult.missingModels : [],
    downloadedModels: Array.isArray(remoteResult?.downloadedModels) ? remoteResult.downloadedModels : [],
    downloadErrors: Array.isArray(remoteResult?.downloadErrors) ? remoteResult.downloadErrors : [],
    unresolvedModels,
    unresolvedNodes,
    restartRequired: !!remoteResult?.restartRequired,
    mode: String(remote?.mode || '').trim(),
    podId: String(remote?.podId || '').trim()
  };
};

const runComfyImageWorkflow = async ({ proxyUrl = '', promptText = '', seed = '', historyTimeoutMs = 15 * 60_000 } = {}) => {
  const cleanProxy = sanitizeComfyProxyUrl(proxyUrl);
  if (!cleanProxy) throw new Error('Comfy proxy URL is required.');
  const workflow = loadPersistedComfyWorkflowTemplate('image');
  if (!workflow?.template) {
    throw new Error('No saved Boreal image API workflow found. Open the Boreal workflow, then save it as the image API workflow first.');
  }
  const patched = patchComfyImageWorkflowInputs({
    workflowTemplate: workflow.template,
    promptText,
    seed
  });
  const clientId = `amelia-comfy-image-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  const enqueue = await comfyApiRequest({
    proxyUrl: cleanProxy,
    endpoint: '/prompt',
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ prompt: patched.prompt, client_id: clientId }),
    timeoutMs: 60_000
  });
  const formatComfyImageErrorDetail = (value = null) => {
    if (value == null) return '';
    if (typeof value === 'string') return value.trim();
    if (typeof value === 'object') {
      try {
        const reason = String(value?.message || value?.error || value?.type || '').trim();
        const details = Array.isArray(value?.details)
          ? value.details.map((entry) => String(entry || '').trim()).filter(Boolean).join(' • ')
          : '';
        const fallback = JSON.stringify(value);
        return [reason, details].filter(Boolean).join(' • ') || fallback;
      } catch (_err) {
        return String(value);
      }
    }
    return String(value).trim();
  };
  if (!enqueue.ok || !enqueue.json || !enqueue.json.prompt_id) {
    throw new Error(
      `Comfy image submit failed (${enqueue.status || 'network'}): ${
        formatComfyImageErrorDetail(enqueue.json?.error || enqueue.json?.message || enqueue.text || enqueue.error || 'unknown error')
      }`
    );
  }
  const promptId = String(enqueue.json.prompt_id || '').trim();
  const startedAt = Date.now();
  let latestEntry = null;
  while (Date.now() - startedAt < Math.max(20_000, Number(historyTimeoutMs || 0))) {
    const history = await comfyApiRequest({
      proxyUrl: cleanProxy,
      endpoint: `/history/${encodeURIComponent(promptId)}`,
      method: 'GET',
      timeoutMs: 20_000
    });
    if (history.ok && history.json) {
      const entry = comfyExtractHistoryEntry(history.json, promptId);
      if (entry) {
        latestEntry = entry;
        const statusText = String(entry?.status?.status_str || '').trim().toLowerCase();
        if (entry?.status?.completed === true) break;
        if (/error|failed|interrupted|cancel/i.test(statusText)) {
          const workflowExecution = buildComfyWorkflowExecutionModel(patched.prompt);
          const failure = extractComfyHistoryFailureMessage(entry, workflowExecution);
          throw new Error(failure.message);
        }
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 2500));
  }
  if (!latestEntry) throw new Error('Timed out waiting for Comfy image history entry.');
  const filesWithUrls = collectComfyOutputFiles(latestEntry).map((file) => ({
    ...file,
    url: buildComfyViewFileUrl(cleanProxy, file)
  }));
  const imageFile =
    filesWithUrls.filter((file) => /\.(png|jpe?g|webp|bmp)$/i.test(String(file?.filename || ''))).pop() ||
    filesWithUrls[filesWithUrls.length - 1] ||
    null;
  if (!imageFile) throw new Error('Comfy completed but no image output was found in history.');
  return {
    promptId,
    workflowName: String(workflow?.name || '').trim(),
    promptText: patched.promptText,
    seed: patched.seed,
    patchedSeed: patched.patchedSeed,
    files: filesWithUrls,
    primaryFile: imageFile
  };
};

const sanitizeComfyProxyUrl = (value = '') => {
  const raw = String(value || '').trim();
  if (!raw) return '';
  try {
    const parsed = new URL(raw);
    if (!/^https?:$/i.test(parsed.protocol)) return '';
    parsed.pathname = parsed.pathname.replace(/\/+$/g, '') || '';
    parsed.search = '';
    parsed.hash = '';
    return parsed.toString().replace(/\/+$/g, '');
  } catch (_err) {
    return '';
  }
};

const buildComfyApiUrl = (proxyUrl = '', endpointPath = '') => {
  const base = sanitizeComfyProxyUrl(proxyUrl);
  if (!base) throw new Error('Comfy proxy URL is missing or invalid.');
  const endpoint = `/${String(endpointPath || '').trim().replace(/^\/+/g, '')}`;
  return `${base}${endpoint}`;
};

const comfyApiRequest = async ({
  proxyUrl = '',
  endpoint = '',
  method = 'GET',
  headers = {},
  body = null,
  timeoutMs = 60_000
} = {}) => {
  const url = buildComfyApiUrl(proxyUrl, endpoint);
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), Math.max(3_000, Number(timeoutMs || 60_000)));
  try {
    const res = await fetch(url, {
      method: String(method || 'GET').trim().toUpperCase(),
      headers: headers && typeof headers === 'object' ? headers : {},
      body,
      signal: controller.signal
    });
    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch (_err) {}
    return {
      ok: !!res.ok,
      status: Number(res.status || 0) || 0,
      json,
      text: text || ''
    };
  } catch (err) {
    return {
      ok: false,
      status: 0,
      json: null,
      text: '',
      error: String(err?.message || 'request failed').trim() || 'request failed'
    };
  } finally {
    clearTimeout(timer);
  }
};

const parseComfyWsPayload = (raw = '') => {
  const text = String(raw || '').trim();
  if (!text) return null;
  let parsed = null;
  try {
    parsed = JSON.parse(text);
  } catch (_err) {
    return null;
  }
  if (Array.isArray(parsed) && parsed.length >= 2) {
    return { type: String(parsed[0] || '').trim(), data: parsed[1] && typeof parsed[1] === 'object' ? parsed[1] : {} };
  }
  if (parsed && typeof parsed === 'object') {
    const type = String(parsed.type || '').trim();
    const data = parsed.data && typeof parsed.data === 'object' ? parsed.data : parsed;
    if (type) return { type, data };
  }
  return null;
};

const createComfyWsMonitor = ({
  proxyUrl = '',
  clientId = '',
  promptId = '',
  nodeLabelById = new Map(),
  nodeMainIdById = new Map(),
  onEvent = null
} = {}) => {
  const emit = typeof onEvent === 'function' ? onEvent : () => {};
  const cleanProxy = sanitizeComfyProxyUrl(proxyUrl);
  const cleanClientId = String(clientId || '').trim();
  const cleanPromptId = String(promptId || '').trim();
  if (!cleanProxy || !cleanClientId || typeof WebSocket !== 'function') return () => {};
  const wsBase = cleanProxy.replace(/^http/i, 'ws').replace(/\/+$/g, '');
  const wsUrl = `${wsBase}/ws?clientId=${encodeURIComponent(cleanClientId)}`;
  let ws = null;
  let closed = false;
  try {
    ws = new WebSocket(wsUrl);
  } catch (_err) {
    return () => {};
  }
  ws.addEventListener('open', () => {
    emit({ phase: 'ws-open', detail: 'Comfy WebSocket connected for live execution events.' });
  });
  ws.addEventListener('message', (event) => {
    if (closed) return;
    const payload = parseComfyWsPayload(event?.data);
    if (!payload) return;
    const type = String(payload.type || '').trim().toLowerCase();
    const data = payload.data && typeof payload.data === 'object' ? payload.data : {};
    const msgPromptId = String(data?.prompt_id || '').trim();
    if (msgPromptId && cleanPromptId && msgPromptId !== cleanPromptId) return;
    if (type === 'status') {
      const queueRemaining = Number(data?.exec_info?.queue_remaining || 0) || 0;
      emit({ phase: 'ws-status', detail: `Queue update: ${queueRemaining} remaining.`, queueRemaining });
      return;
    }
    if (type === 'executing') {
      const nodeId = String(data?.node || '').trim();
      const mainNodeId = nodeMainIdById.get(nodeId) || nodeId;
      const nodeLabel = nodeLabelById.get(nodeId) || nodeLabelById.get(mainNodeId) || '';
      emit({
        phase: 'executing',
        detail: nodeLabel ? `Executing node: ${nodeLabel}` : nodeId ? `Executing node: ${nodeId}` : 'Execution completed.',
        currentNode: mainNodeId,
        currentNodeLabel: nodeLabel,
        meta: nodeId && nodeId !== mainNodeId ? { rawNodeId: nodeId } : undefined,
        promptId: cleanPromptId || msgPromptId
      });
      return;
    }
    if (type === 'progress') {
      const nodeId = String(data?.node || '').trim();
      const mainNodeId = nodeMainIdById.get(nodeId) || nodeId;
      const nodeLabel = nodeLabelById.get(nodeId) || nodeLabelById.get(mainNodeId) || '';
      const value = Number(data?.value || 0) || 0;
      const max = Number(data?.max || 0) || 0;
      const pct = max > 0 ? Math.max(0, Math.min(100, Math.round((value / max) * 100))) : 0;
      emit({
        phase: 'executing',
        detail: nodeLabel ? `Executing node: ${nodeLabel}` : nodeId ? `Executing node: ${nodeId}` : 'Executing node...',
        currentNode: mainNodeId,
        currentNodeLabel: nodeLabel,
        progressPercent: pct,
        progressValue: value,
        progressMax: max,
        meta: nodeId && nodeId !== mainNodeId ? { rawNodeId: nodeId } : undefined,
        promptId: cleanPromptId || msgPromptId
      });
      return;
    }
    if (type === 'execution_cached') {
      const cachedCount = Array.isArray(data?.nodes) ? data.nodes.length : 0;
      emit({ phase: 'ws-cached', detail: `Execution cache used for ${cachedCount} node(s).`, promptId: cleanPromptId || msgPromptId });
      return;
    }
    if (type === 'execution_error') {
      const rawNodeId = String(data?.node_id || data?.node || '').trim();
      const mainNodeId = nodeMainIdById.get(rawNodeId) || rawNodeId;
      const nodeLabel = nodeLabelById.get(rawNodeId) || nodeLabelById.get(mainNodeId) || '';
      const msg = formatComfyFailureMessage({
        message: data?.exception_message || data?.message || '',
        exceptionType: data?.exception_type || '',
        nodeId: rawNodeId,
        nodeLabel,
        traceback: data?.traceback || data?.exception_traceback || []
      });
      emit({
        phase: 'error',
        detail: msg,
        status: 'error',
        currentNode: mainNodeId,
        currentNodeLabel: nodeLabel,
        promptId: cleanPromptId || msgPromptId,
        meta: { error: msg, rawNodeId }
      });
      return;
    }
    if (type === 'execution_success') {
      emit({ phase: 'ws-success', detail: 'Comfy reported execution_success.', promptId: cleanPromptId || msgPromptId });
    }
  });
  ws.addEventListener('error', () => {
    emit({ phase: 'ws-error', detail: 'Comfy WebSocket error (continuing via HTTP polling).' });
  });
  ws.addEventListener('close', () => {
    emit({ phase: 'ws-close', detail: 'Comfy WebSocket closed.' });
  });
  return () => {
    closed = true;
    try {
      ws?.close?.();
    } catch (_err) {}
  };
};

const comfyWorkflowPathFromValue = (value = '') => {
  let raw = String(value || '').trim();
  if (!raw) return '';
  if (/^https?:\/\//i.test(raw)) {
    try {
      const parsed = new URL(raw);
      raw = `${parsed.pathname || ''}${parsed.search || ''}`.trim();
    } catch (_err) {}
  }
  raw = raw.replace(/\\/g, '/').trim();
  if (!raw) return '';
  raw = raw.replace(/^\/+/, '');
  raw = raw.replace(/^api\/workflow_templates\/+/i, '');
  raw = raw.replace(/^workflow_templates\/+/i, '');
  raw = raw.replace(/^\/+/, '');
  const qIndex = raw.indexOf('?');
  const hIndex = raw.indexOf('#');
  const cutAt = [qIndex, hIndex].filter((idx) => idx >= 0).sort((a, b) => a - b)[0];
  if (Number.isFinite(cutAt)) raw = raw.slice(0, cutAt).trim();
  return raw.replace(/^\/+/, '');
};

const comfyWorkflowDisplayNameFromPath = (pathValue = '', fallback = 'workflow_api.json') => {
  const normalized = comfyWorkflowPathFromValue(pathValue);
  const fileName = path.basename(normalized || '').trim();
  if (fileName) return fileName;
  return String(fallback || 'workflow_api.json').trim() || 'workflow_api.json';
};

const looksLikeComfyWorkflowTemplate = (value = null) => {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
  const keys = Object.keys(value);
  if (!keys.length) return false;
  const firstNode = value[keys[0]];
  return !!(firstNode && typeof firstNode === 'object' && firstNode.class_type);
};

const collectComfyWorkflowCatalogCandidates = (payload = null) => {
  const dedup = new Map();
  const visited = new WeakSet();

  const pushCandidate = ({ pathValue = '', name = '', category = '', source = '' } = {}) => {
    let cleanPath = comfyWorkflowPathFromValue(pathValue);
    const cleanCategory = String(category || '').trim().replace(/\\/g, '/').replace(/^\/+|\/+$/g, '');
    const cleanName = String(name || '').trim();
    if (!cleanPath && cleanName) {
      cleanPath = cleanCategory ? `${cleanCategory}/${cleanName}` : cleanName;
    }
    cleanPath = comfyWorkflowPathFromValue(cleanPath);
    if (!cleanPath) return;
    const key = cleanPath.toLowerCase();
    if (dedup.has(key)) return;
    dedup.set(key, {
      id: cleanPath,
      path: cleanPath,
      name: comfyWorkflowDisplayNameFromPath(cleanPath, cleanName || 'workflow_api.json'),
      category: cleanCategory,
      source: String(source || '').trim() || 'catalog'
    });
  };

  const visit = (value, context = {}) => {
    if (value == null) return;
    if (typeof value === 'string') {
      const text = String(value || '').trim();
      if (!text) return;
      const hasCategory = String(context?.category || '').trim();
      if (/\.json(\?|#|$)/i.test(text) || /workflow_templates/i.test(text) || hasCategory) {
        pushCandidate({
          pathValue: text,
          name: context?.name || '',
          category: context?.category || '',
          source: context?.source || 'catalog'
        });
      }
      return;
    }
    if (Array.isArray(value)) {
      value.forEach((entry) => {
        const entryName = String(entry?.name || entry?.title || entry?.label || '').trim();
        visit(entry, {
          ...context,
          name: entryName || context?.name || ''
        });
      });
      return;
    }
    if (typeof value !== 'object') return;
    if (visited.has(value)) return;
    visited.add(value);
    if (looksLikeComfyWorkflowTemplate(value)) return;

    const explicitPath =
      value?.path ||
      value?.file ||
      value?.filename ||
      value?.workflow ||
      value?.workflowPath ||
      value?.workflow_path ||
      value?.url ||
      value?.href ||
      '';
    const explicitName = String(value?.name || value?.title || value?.label || value?.id || context?.name || '').trim();
    const explicitCategory = String(value?.category || value?.bundle || value?.pack || context?.category || '').trim();
    if (explicitPath) {
      pushCandidate({
        pathValue: explicitPath,
        name: explicitName,
        category: explicitCategory,
        source: context?.source || 'catalog'
      });
    }

    Object.entries(value).forEach(([key, child]) => {
      const cleanKey = String(key || '').trim();
      if (!cleanKey) return;
      const isMetaKey = /^(name|title|label|id|path|file|filename|workflow|workflowPath|workflow_path|url|href|description|thumbnail|icon|preview|tags|type|version)$/i.test(
        cleanKey
      );
      if (isMetaKey) return;
      const nextCategory =
        context?.category ||
        (/^(templates?|workflows?|items?|entries?|data|results|list)$/i.test(cleanKey) ? '' : cleanKey);
      visit(child, {
        ...context,
        category: nextCategory || context?.category || '',
        name: context?.name || ''
      });
    });
  };

  visit(payload, { category: '', name: '', source: 'catalog' });
  return [...dedup.values()];
};

const buildComfyWorkflowFetchEndpoints = ({ pathValue = '', category = '', name = '' } = {}) => {
  const cleanPath = comfyWorkflowPathFromValue(pathValue);
  const cleanCategory = String(category || '').trim().replace(/\\/g, '/').replace(/^\/+|\/+$/g, '');
  const cleanName = String(name || '').trim();
  const candidates = [];
  const seen = new Set();

  const encodeWorkflowPath = (value = '') =>
    String(value || '')
      .split('/')
      .filter(Boolean)
      .map((part) => encodeURIComponent(String(part || '').trim()))
      .join('/');

  const add = (value = '') => {
    const raw = encodeWorkflowPath(String(value || '').trim());
    if (!raw) return;
    const endpoint = `/${raw.replace(/^\/+/g, '')}`;
    const key = endpoint.toLowerCase();
    if (seen.has(key)) return;
    seen.add(key);
    candidates.push(endpoint);
  };

  const withJsonVariants = (value = '') => {
    const raw = String(value || '').trim().replace(/^\/+/g, '');
    if (!raw) return [];
    if (/\.json$/i.test(raw)) {
      return [raw, raw.replace(/\.json$/i, '')].filter(Boolean);
    }
    return [raw, `${raw}.json`];
  };

  if (cleanPath) {
    const relVariants = withJsonVariants(cleanPath);
    relVariants.forEach((rel) => {
      add(`api/workflow_templates/${rel}`);
      add(`workflow_templates/${rel}`);
      add(rel);
    });
  }
  if (cleanCategory && cleanName) {
    const relBase = `${cleanCategory}/${cleanName}`.replace(/^\/+/g, '');
    const relVariants = withJsonVariants(relBase);
    relVariants.forEach((rel) => {
      add(`api/workflow_templates/${rel}`);
      add(`workflow_templates/${rel}`);
    });
  }
  return candidates;
};

const fetchComfyWorkflowTemplateFromCatalogEntry = async ({ proxyUrl = '', entry = null, timeoutMs = 25_000 } = {}) => {
  const base = sanitizeComfyProxyUrl(proxyUrl);
  if (!base) throw new Error('Comfy proxy URL is missing.');
  const pathValue = String(entry?.path || entry?.id || entry?.workflowPath || '').trim();
  const name = String(entry?.name || '').trim();
  const category = String(entry?.category || '').trim();
  const endpoints = buildComfyWorkflowFetchEndpoints({ pathValue, category, name });
  if (!endpoints.length) {
    throw new Error('Workflow entry is missing a template path.');
  }
  let lastError = '';
  for (const endpoint of endpoints) {
    const res = await comfyApiRequest({
      proxyUrl: base,
      endpoint,
      method: 'GET',
      timeoutMs: Math.max(4_000, Number(timeoutMs || 25_000))
    });
    if (!res.ok || !res.json || typeof res.json !== 'object') {
      lastError = String(res?.error || res?.text || `HTTP ${res?.status || 0}`).trim();
      continue;
    }
    try {
      const template = normalizeComfyWorkflowPrompt(res.json);
      return {
        template,
        endpoint,
        workflowName: comfyWorkflowDisplayNameFromPath(pathValue || endpoint, name || 'workflow_api.json')
      };
    } catch (err) {
      lastError = String(err?.message || '').trim() || 'Workflow is not API format.';
    }
  }
  throw new Error(lastError || 'Could not load API workflow JSON from selected template.');
};

const resolveComfyProxyUrlForCatalog = ({ proxyUrl = '', podId = '' } = {}) => {
  const direct = sanitizeComfyProxyUrl(proxyUrl);
  if (direct) return direct;
  const env = getRunpodComfyEnv({});
  const state = loadRunpodComfyState();
  const statePodId = String(podId || state?.podId || env?.podId || '').trim();
  const guessed = sanitizeComfyProxyUrl(state?.proxyUrl || '');
  if (guessed) return guessed;
  return buildComfyProxyUrl(statePodId, env.comfyPort);
};

const listComfyApiWorkflowTemplates = async ({ proxyUrl = '', target = 'video' } = {}) => {
  const base = sanitizeComfyProxyUrl(proxyUrl);
  if (!base) throw new Error('Comfy proxy URL is unavailable. Connect ComfyUI first.');

  let catalogPayload = null;
  let catalogEndpoint = '';
  const endpoints = ['/api/workflow_templates', '/workflow_templates'];
  let catalogError = '';
  for (const endpoint of endpoints) {
    const res = await comfyApiRequest({
      proxyUrl: base,
      endpoint,
      method: 'GET',
      timeoutMs: 25_000
    });
    if (res.ok && res.json && typeof res.json === 'object') {
      catalogPayload = res.json;
      catalogEndpoint = endpoint;
      break;
    }
    catalogError = String(res?.error || res?.text || `HTTP ${res?.status || 0}`).trim();
  }
  if (!catalogPayload) {
    throw new Error(catalogError || 'Comfy did not return workflow templates.');
  }

  const rawCandidates = collectComfyWorkflowCatalogCandidates(catalogPayload);
  const candidateLimit = 500;
  const candidates = rawCandidates.slice(0, candidateLimit);
  const apiWorkflows = candidates.map((candidate) => {
    const pathValue = String(candidate?.path || candidate?.id || '').trim();
    const category = String(candidate?.category || '').trim();
    const name = String(candidate?.name || comfyWorkflowDisplayNameFromPath(pathValue, pathValue || 'workflow_api')).trim();
    const previewEndpoint = buildComfyWorkflowFetchEndpoints({ pathValue, category, name })[0] || '';
    return {
      id: pathValue,
      path: pathValue,
      name: name || 'workflow_api',
      category,
      endpoint: String(previewEndpoint || '').trim(),
      validated: false
    };
  });

  apiWorkflows.sort((a, b) => {
    const catA = String(a?.category || '').trim().toLowerCase();
    const catB = String(b?.category || '').trim().toLowerCase();
    if (catA !== catB) return catA.localeCompare(catB);
    return String(a?.name || '').trim().toLowerCase().localeCompare(String(b?.name || '').trim().toLowerCase());
  });

  try {
    const persisted = loadPersistedComfyWorkflowTemplate(target);
    if (persisted?.template) {
      const savedId = 'persisted://current';
      const existingIdx = apiWorkflows.findIndex((entry) => String(entry?.id || '').trim() === savedId);
      const savedEntry = {
        id: savedId,
        path: savedId,
        name: String(persisted?.name || 'saved_workflow_api.json').trim() || 'saved_workflow_api.json',
        category: 'saved',
        endpoint: '',
        source: 'persisted',
        workflowPath: String(persisted?.path || '').trim()
      };
      if (existingIdx >= 0) apiWorkflows[existingIdx] = { ...apiWorkflows[existingIdx], ...savedEntry };
      else apiWorkflows.unshift(savedEntry);
    }
  } catch (_err) {}

  return {
    workflows: apiWorkflows,
    catalogEndpoint: String(catalogEndpoint || '').trim(),
    scannedCandidates: Number(candidates.length || 0) || 0,
    totalCandidates: Number(rawCandidates.length || 0) || 0
  };
};

const buildComfyEditorLoadWorkflowScript = (workflow = null) => `
(async () => {
  const workflow = ${JSON.stringify(workflow)};
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const resolveApp = () => globalThis.app || globalThis.comfyApp || globalThis.ComfyApp?.app || null;
  let app = resolveApp();
  for (let i = 0; i < 80 && (!app || typeof app.loadGraphData !== 'function'); i += 1) {
    await sleep(250);
    app = resolveApp();
  }
  if (!app || typeof app.loadGraphData !== 'function') {
    return { loaded: false, error: 'Comfy visual editor is not ready yet.' };
  }
  await app.loadGraphData(workflow);
  try { app.graph?.setDirtyCanvas?.(true, true); } catch (_err) {}
  return { loaded: true };
})()
`;

const fetchComfyUiWorkflowJson = async (url = '') => {
  const cleanUrl = String(url || '').trim();
  if (!/^https?:\/\//i.test(cleanUrl)) throw new Error('Workflow URL must be http(s).');
  const res = await fetch(cleanUrl);
  if (!res.ok) throw new Error(`Workflow download failed: HTTP ${res.status}`);
  const json = await res.json();
  if (!looksLikeComfyUiWorkflow(json)) throw new Error('Downloaded workflow is not Comfy UI workflow format.');
  return json;
};

const COMFY_EDITOR_CAPTURE_WORKFLOW_SCRIPT = `
(async () => {
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const resolveApp = () => globalThis.app || globalThis.comfyApp || globalThis.ComfyApp?.app || null;
  let app = resolveApp();
  for (let i = 0; i < 80 && (!app || !app.graph); i += 1) {
    await sleep(250);
    app = resolveApp();
  }
  if (!app || !app.graph) {
    return { success: false, error: 'Comfy visual editor is not ready yet.' };
  }
  if (typeof app.graph.serialize !== 'function') {
    return { success: false, error: 'Comfy graph serializer is unavailable.' };
  }
  const workflow = app.graph.serialize();
  let apiWorkflow = null;
  if (typeof app.graphToPrompt === 'function') {
    const promptResult = await app.graphToPrompt();
    apiWorkflow = promptResult?.output || promptResult?.prompt || promptResult?.api || null;
  } else if (typeof globalThis.graphToPrompt === 'function') {
    const promptResult = await globalThis.graphToPrompt();
    apiWorkflow = promptResult?.output || promptResult?.prompt || promptResult?.api || null;
  }
  if (!apiWorkflow || typeof apiWorkflow !== 'object' || Array.isArray(apiWorkflow)) {
    return { success: false, error: 'Could not export API prompt from the Comfy visual editor.' };
  }
  return {
    success: true,
    workflow,
    apiWorkflow,
    workflowName: String(document.title || 'comfy_visual_workflow').trim() || 'comfy_visual_workflow'
  };
})()
`;

const waitForEditorStep = async (windowRef, action, { timeoutMs = 30_000, abortMessage = 'Comfy workflow editor was closed.' } = {}) => {
  if (!windowRef || windowRef.isDestroyed()) throw new Error(abortMessage);
  return await new Promise((resolve, reject) => {
    let settled = false;
    const cleanup = () => {
      if (typeof timer !== 'undefined' && timer) clearTimeout(timer);
      if (windowRef && !windowRef.isDestroyed()) windowRef.removeListener('closed', onClosed);
    };
    const finishResolve = (value) => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve(value);
    };
    const finishReject = (error) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(error instanceof Error ? error : new Error(String(error || abortMessage).trim() || abortMessage));
    };
    const onClosed = () => finishReject(new Error(abortMessage));
    const timer = setTimeout(() => {
      finishReject(new Error('Timed out while opening the Comfy workflow editor.'));
    }, Math.max(1_000, Number(timeoutMs) || 30_000));
    windowRef.once('closed', onClosed);
    Promise.resolve()
      .then(action)
      .then(finishResolve)
      .catch(finishReject);
  });
};

const openComfyWorkflowEditorWindow = async ({ proxyUrl = '', loadSavedEditable = true, target = 'video', workflowUrl = '' } = {}) => {
  const base = sanitizeComfyProxyUrl(proxyUrl);
  if (!base) throw new Error('Comfy proxy URL is unavailable. Connect ComfyUI first.');
  let loadedEditable = false;
  let loadWarning = '';
  let created = false;
  let workflowToLoad = null;
  let workflowLoadedFromUrl = false;
  const cleanWorkflowUrl = String(workflowUrl || '').trim();
  if (cleanWorkflowUrl) {
    workflowToLoad = await fetchComfyUiWorkflowJson(cleanWorkflowUrl);
    workflowLoadedFromUrl = true;
  }
  if (!comfyWorkflowEditorWindow || comfyWorkflowEditorWindow.isDestroyed()) {
    created = true;
    comfyWorkflowEditorWindow = new BrowserWindow({
      width: 1500,
      height: 980,
      autoHideMenuBar: false,
      title: 'ComfyUI Visual Workflow Editor',
      webPreferences: {
        contextIsolation: true,
        sandbox: true,
        nodeIntegration: false
      }
    });
    comfyWorkflowEditorWindow.on('closed', () => {
      comfyWorkflowEditorWindow = null;
    });
  }
  comfyWorkflowEditorWindow.show();
  comfyWorkflowEditorWindow.focus();
  const currentUrl = String(comfyWorkflowEditorWindow.webContents.getURL() || '').trim().replace(/\/+$/g, '');
  if (currentUrl !== base.replace(/\/+$/g, '')) {
    await waitForEditorStep(
      comfyWorkflowEditorWindow,
      () => comfyWorkflowEditorWindow.loadURL(base),
      { abortMessage: 'Comfy workflow editor was closed before it finished opening.' }
    );
  }
  if (workflowToLoad || (loadSavedEditable && created)) {
    const snapshot = workflowToLoad ? { workflow: workflowToLoad } : loadComfyEditableWorkflowSnapshot(target);
    if (snapshot?.workflow) {
      try {
        const loadResult = await waitForEditorStep(
          comfyWorkflowEditorWindow,
          () => comfyWorkflowEditorWindow.webContents.executeJavaScript(
            buildComfyEditorLoadWorkflowScript(snapshot.workflow),
            true
          ),
          { abortMessage: 'Comfy workflow editor was closed before the workflow finished loading.' }
        );
        loadedEditable = !!loadResult?.loaded;
        loadWarning = loadedEditable ? '' : String(loadResult?.error || 'Saved editable workflow could not be loaded.').trim();
      } catch (err) {
        loadWarning = String(err?.message || 'Saved editable workflow could not be loaded.').trim();
      }
    }
  }
  return {
    success: true,
    editorOpen: true,
    loadedEditable,
    loadedWorkflowUrl: workflowLoadedFromUrl ? cleanWorkflowUrl : '',
    editableWorkflowPath: fs.existsSync(getComfyWorkflowStorageFiles(target).editableFile) ? getComfyWorkflowStorageFiles(target).editableFile : '',
    warning: loadWarning
  };
};

const saveComfyEditorWorkflowAsApi = async ({ workflowName = '', target = 'video' } = {}) => {
  if (!comfyWorkflowEditorWindow || comfyWorkflowEditorWindow.isDestroyed()) {
    throw new Error('Open the Comfy visual workflow editor first.');
  }
  const capture = await comfyWorkflowEditorWindow.webContents.executeJavaScript(COMFY_EDITOR_CAPTURE_WORKFLOW_SCRIPT, true);
  if (!capture?.success) {
    throw new Error(String(capture?.error || 'Could not capture Comfy editor workflow.').trim() || 'Could not capture Comfy editor workflow.');
  }
  const cleanName =
    String(workflowName || capture?.workflowName || 'visual_editor_workflow')
      .trim()
      .replace(/\.json$/i, '')
      .replace(/[^\w.-]+/g, '_')
      .replace(/^_+|_+$/g, '') || 'visual_editor_workflow';
  const apiName = `${cleanName}_api.json`;
  const savedApi = persistComfyWorkflowTemplate({
    workflowTemplate: capture.apiWorkflow,
    workflowName: apiName,
    target
  });
  const savedEditable = persistComfyEditableWorkflowSnapshot({
    workflow: capture.workflow,
    workflowName: `${cleanName}.json`,
    target
  });
  return {
    success: true,
    workflowName: String(savedApi?.name || apiName).trim(),
    workflowPath: String(savedApi?.path || '').trim(),
    editableWorkflowPath: String(savedEditable?.path || '').trim(),
    workflowSource: 'visual-editor'
  };
};

const comfyUploadInputFile = async ({ proxyUrl = '', filePath = '', subfolder = '', overwrite = true } = {}) => {
  const sourcePath = path.resolve(expandHomePath(String(filePath || '').trim()));
  if (!sourcePath || !fs.existsSync(sourcePath)) throw new Error(`Input file not found: ${filePath}`);
  const fileName = path.basename(sourcePath);
  const mime = guessMime(fileName) || 'application/octet-stream';
  const form = new FormData();
  form.append('image', new Blob([fs.readFileSync(sourcePath)], { type: mime }), fileName);
  if (String(subfolder || '').trim()) form.append('subfolder', String(subfolder || '').trim());
  form.append('overwrite', overwrite ? 'true' : 'false');
  const upload = await comfyApiRequest({
    proxyUrl,
    endpoint: '/upload/image',
    method: 'POST',
    body: form,
    timeoutMs: 120_000
  });
  if (!upload.ok || !upload.json || typeof upload.json !== 'object') {
    throw new Error(
      `Comfy upload failed (${upload.status || 'network'}): ${String(upload.json?.error || upload.text || upload.error || 'unknown error').trim()}`
    );
  }
  return {
    name: String(upload.json?.name || fileName).trim() || fileName,
    subfolder: String(upload.json?.subfolder || '').trim(),
    type: String(upload.json?.type || 'input').trim() || 'input'
  };
};

const comfyExtractHistoryEntry = (historyPayload = null, promptId = '') => {
  if (!historyPayload || typeof historyPayload !== 'object') return null;
  const id = String(promptId || '').trim();
  if (id && historyPayload[id] && typeof historyPayload[id] === 'object') return historyPayload[id];
  if (id && Array.isArray(historyPayload?.history)) {
    const match = historyPayload.history.find((entry) => String(entry?.prompt_id || '').trim() === id);
    if (match && typeof match === 'object') return match;
  }
  if (id && Array.isArray(historyPayload)) {
    const match = historyPayload.find((entry) => String(entry?.prompt_id || '').trim() === id);
    if (match && typeof match === 'object') return match;
  }
  return null;
};

const collectComfyOutputFiles = (entry = null) => {
  const files = [];
  const visit = (value) => {
    if (!value) return;
    if (Array.isArray(value)) {
      value.forEach((item) => visit(item));
      return;
    }
    if (typeof value !== 'object') return;
    const filename = String(value?.filename || '').trim();
    if (filename) {
      files.push({
        filename,
        subfolder: String(value?.subfolder || '').trim(),
        type: String(value?.type || 'output').trim() || 'output',
        format: String(value?.format || '').trim()
      });
    }
    Object.values(value).forEach((nested) => visit(nested));
  };
  visit(entry?.outputs || entry);
  const dedup = new Map();
  files.forEach((file) => {
    const key = `${file.filename}||${file.subfolder}||${file.type}`;
    if (!dedup.has(key)) dedup.set(key, file);
  });
  return [...dedup.values()];
};

const buildComfyViewFileUrl = (proxyUrl = '', file = null) => {
  if (!file || !file.filename) return '';
  const base = sanitizeComfyProxyUrl(proxyUrl);
  if (!base) return '';
  const params = new URLSearchParams();
  params.set('filename', String(file.filename || '').trim());
  params.set('subfolder', String(file.subfolder || '').trim());
  params.set('type', String(file.type || 'output').trim() || 'output');
  return `${base}/view?${params.toString()}`;
};

const classifyComfyFailure = (text = '') => {
  const raw = String(text || '').trim();
  if (/cuda.*out of memory|outofmemory|vram|allocation on device|memory allocation|not enough.*memory/i.test(raw)) {
    return 'GPU memory / VRAM';
  }
  if (/system ram|ram|cannot allocate memory|std::bad_alloc|malloc|oom-kill|killed/i.test(raw)) {
    return 'System RAM';
  }
  if (/model.*not found|checkpoint.*not found|no such file|filenotfound|missing.*model|does not exist/i.test(raw)) {
    return 'Missing model/file';
  }
  if (/invalid.*input|validation|bad request|required input|prompt outputs failed validation/i.test(raw)) {
    return 'Workflow validation';
  }
  if (/interrupt|cancel/i.test(raw)) {
    return 'Interrupted';
  }
  return 'ComfyUI execution';
};

const formatComfyFailureMessage = ({
  message = '',
  exceptionType = '',
  nodeId = '',
  nodeLabel = '',
  traceback = []
} = {}) => {
  const parts = [];
  const base = String(message || '').trim();
  const type = String(exceptionType || '').trim();
  const node = String(nodeLabel || nodeId || '').trim();
  const traceText = Array.isArray(traceback) ? traceback.map((line) => String(line || '').trim()).filter(Boolean).join('\n') : String(traceback || '').trim();
  const combined = [base, type, traceText].filter(Boolean).join('\n');
  const category = classifyComfyFailure(combined);
  parts.push(`${category}: ${base || type || 'ComfyUI reported an execution failure.'}`);
  if (type && !parts[0].includes(type)) parts.push(`Exception: ${type}`);
  if (node) parts.push(`Node: ${node}${nodeId && node !== nodeId ? ` (${nodeId})` : ''}`);
  if (/gpu memory|vram/i.test(category)) {
    parts.push('Likely fix: use a GPU with more VRAM, reduce resolution/frames/batch size, or unload other models.');
  } else if (/system ram/i.test(category)) {
    parts.push('Likely fix: choose a pod with more RAM or reduce model/workflow memory use.');
  }
  return parts.join('\n');
};

const getComfyMainNodeId = (nodeId = '') => {
  const clean = String(nodeId || '').trim();
  if (!clean) return '';
  return clean.includes(':') ? clean.split(':')[0].trim() : clean;
};

const looksLikeUuidText = (value = '') =>
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(String(value || '').trim());

const formatComfyEditableNodeLabel = (node = null, fallbackId = '') => {
  if (!node || typeof node !== 'object') return String(fallbackId || '').trim();
  const title = String(node?.title || '').trim();
  if (title) return title;
  const nodeName = String(node?.properties?.['Node name for S&R'] || '').trim();
  if (nodeName) return nodeName;
  const type = String(node?.type || '').trim();
  if (type && !looksLikeUuidText(type)) return type;
  const id = String(fallbackId || node?.id || '').trim();
  return id ? `Subgraph ${id}` : 'Workflow node';
};

const buildComfyWorkflowExecutionModel = (prompt = null) => {
  const promptObj = prompt && typeof prompt === 'object' && !Array.isArray(prompt) ? prompt : {};
  const rawEntries = Object.entries(promptObj).filter(([, node]) => node && typeof node === 'object' && node.class_type);
  const rootOrder = [];
  const rootChildren = new Map();
  const nodeMainIdById = new Map();
  rawEntries.forEach(([rawNodeId]) => {
    const rawId = String(rawNodeId || '').trim();
    const mainId = getComfyMainNodeId(rawId);
    if (!rawId || !mainId) return;
    nodeMainIdById.set(rawId, mainId);
    if (!rootChildren.has(mainId)) {
      rootChildren.set(mainId, []);
      rootOrder.push(mainId);
    }
    rootChildren.get(mainId).push(rawId);
  });

  const editableNodes = new Map();
  try {
    const snapshot = loadComfyEditableWorkflowSnapshot();
    const nodes = Array.isArray(snapshot?.workflow?.nodes) ? snapshot.workflow.nodes : [];
    nodes.forEach((node, index) => {
      const id = String(node?.id || '').trim();
      if (!id) return;
      editableNodes.set(id, { node, index });
    });
  } catch (_err) {}

  const nodeLabelById = new Map();
  const workflowNodes = rootOrder
    .map((mainId, index) => {
      const children = rootChildren.get(mainId) || [];
      const rootApiNode = promptObj[mainId] && typeof promptObj[mainId] === 'object' ? promptObj[mainId] : null;
      const firstChildNode = promptObj[children[0]] && typeof promptObj[children[0]] === 'object' ? promptObj[children[0]] : null;
      const editable = editableNodes.get(mainId);
      const title = String(editable?.node?.title || rootApiNode?._meta?.title || '').trim();
      const classType = String(rootApiNode?.class_type || editable?.node?.type || firstChildNode?.class_type || '').trim();
      const apiTitle = String(rootApiNode?._meta?.title || firstChildNode?._meta?.title || '').trim();
      const visualLabel = editable?.node ? formatComfyEditableNodeLabel(editable.node, mainId) : '';
      const label = String(visualLabel || apiTitle || (children.length > 1 ? `Subgraph ${mainId}` : classType) || mainId).trim();
      nodeLabelById.set(mainId, label);
      children.forEach((rawId) => nodeLabelById.set(rawId, label));
      return {
        nodeId: mainId,
        order: Number(editable?.index ?? index) || index,
        title: title || label,
        classType: looksLikeUuidText(classType) ? 'Subgraph' : classType,
        label,
        rawNodeCount: children.length,
        isMainGraphNode: true
      };
    })
    .sort((a, b) => {
      const byOrder = Number(a?.order || 0) - Number(b?.order || 0);
      if (byOrder !== 0) return byOrder;
      return String(a?.nodeId || '').localeCompare(String(b?.nodeId || ''), undefined, { numeric: true });
    })
    .map((node, order) => ({ ...node, order }));

  return { workflowNodes, nodeLabelById, nodeMainIdById };
};

const extractComfyHistoryFailureMessage = (entry = null, { nodeLabelById = new Map(), nodeMainIdById = new Map() } = {}) => {
  const messages = Array.isArray(entry?.status?.messages) ? entry.status.messages : [];
  let best = {};
  const visit = (value = null) => {
    if (value == null) return;
    if (Array.isArray(value)) {
      const type = String(value[0] || '').trim();
      const payload = value[1] && typeof value[1] === 'object' ? value[1] : null;
      if (/error|failed|exception|interrupt|cancel/i.test(type)) {
        best = { ...best, type, ...(payload || {}) };
      }
      value.forEach((item) => visit(item));
      return;
    }
    if (typeof value === 'object') {
      const type = String(value?.type || value?.message_type || '').trim();
      const data = value?.data && typeof value.data === 'object' ? value.data : null;
      const msg = String(value?.message || value?.exception_message || data?.exception_message || data?.message || '').trim();
      if (msg || /error|failed|exception|interrupt|cancel/i.test(type)) {
        best = {
          ...best,
          ...value,
          ...(data || {}),
          type: type || best.type || '',
          message: msg || best.message || ''
        };
      }
      Object.values(value).forEach((item) => visit(item));
      return;
    }
    const text = String(value || '').trim();
    if (text && /error|failed|exception|interrupt|cancel|memory|cuda|traceback|validation/i.test(text)) {
      best = { ...best, message: [best.message, text].filter(Boolean).join(' | ') };
    }
  };
  messages.forEach((msg) => visit(msg));
  const rawNodeId = String(best?.node_id || best?.node || best?.executed_node_id || best?.current_node || '').trim();
  const mainNodeId = nodeMainIdById.get(rawNodeId) || rawNodeId;
  const nodeLabel = nodeLabelById.get(rawNodeId) || nodeLabelById.get(mainNodeId) || '';
  const statusText = String(entry?.status?.status_str || '').trim();
  const message = String(best?.exception_message || best?.message || '').trim() || `Comfy workflow failed with status "${statusText || 'unknown'}".`;
  return {
    message: formatComfyFailureMessage({
      message,
      exceptionType: best?.exception_type || best?.type || '',
      nodeId: rawNodeId || mainNodeId,
      nodeLabel,
      traceback: best?.traceback || best?.exception_traceback || []
    }),
    rawNodeId,
    mainNodeId,
    nodeLabel
  };
};

const runComfyWorkflowSegment = async ({
  proxyUrl = '',
  workflowTemplate = null,
  audioSegmentPath = '',
  imagePath = '',
  promptText = '',
  lengthSeconds = 10,
  stage1SeedControl = 'random',
  stage1Seed = '',
  preferredOutputNodeId = '',
  segmentIndex = 1,
  segmentTotal = 1,
  historyTimeoutMs = 15 * 60_000,
  onProgress = null
} = {}) => {
  const notify = (payload = {}) => {
    if (typeof onProgress !== 'function') return;
    try {
      onProgress({
        segmentIndex: Number(segmentIndex || 1) || 1,
        segmentTotal: Number(segmentTotal || 1) || 1,
        ...payload
      });
    } catch (_err) {}
  };
  const cleanProxy = sanitizeComfyProxyUrl(proxyUrl);
  if (!cleanProxy) throw new Error('Comfy proxy URL is required.');
  notify({ phase: 'start', detail: 'Starting segment generation.' });
  notify({ phase: 'upload-audio', detail: 'Sending audio segment to ComfyUI...' });
  const audioUpload = await comfyUploadInputFile({ proxyUrl: cleanProxy, filePath: audioSegmentPath, subfolder: '' });
  notify({
    phase: 'upload-audio-received',
    detail: `ComfyUI received audio input: ${String(audioUpload?.name || '').trim() || 'audio'}.`,
    meta: { audioFileName: String(audioUpload?.name || '').trim() }
  });
  notify({ phase: 'upload-image', detail: 'Sending first-frame image to ComfyUI...' });
  const imageUpload = await comfyUploadInputFile({ proxyUrl: cleanProxy, filePath: imagePath, subfolder: '' });
  notify({
    phase: 'upload-image-received',
    detail: `ComfyUI received image input: ${String(imageUpload?.name || '').trim() || 'image'}.`,
    meta: { imageFileName: String(imageUpload?.name || '').trim() }
  });
  notify({ phase: 'patch-workflow', detail: 'Injecting prompt and length values into workflow...' });
  const patched = patchComfyWorkflowInputs({
    workflowTemplate,
    promptText,
    audioFileName: audioUpload.name,
    imageFileName: imageUpload.name,
    lengthSeconds,
    stage1SeedControl,
    stage1Seed
  });
  const workflowExecution = buildComfyWorkflowExecutionModel(patched?.prompt || {});
  const workflowNodes = workflowExecution.workflowNodes;
  const nodeLabelById = workflowExecution.nodeLabelById;
  const nodeMainIdById = workflowExecution.nodeMainIdById;
  notify({
    phase: 'patch-workflow-received',
    detail: `Comfy workflow inputs patched successfully (prompt + length${String(patched?.stage1Seed || '').trim() ? ` + seed ${String(patched.stage1Seed).trim()}` : ''}).`,
    meta: {
      promptText: String(promptText || '').trim(),
      lengthSeconds: Number(patched?.lengthSeconds || 0) || 0,
      stage1SeedControl: String(patched?.stage1SeedControl || 'random').trim(),
      stage1Seed: String(patched?.stage1Seed || '').trim(),
      lengthPatchFlags: patched?.lengthPatchFlags || {},
      patchedLengthTargets: Array.isArray(patched?.patchedLengthTargets) ? patched.patchedLengthTargets : [],
      workflowNodes
    }
  });
  const clientId = `amelia-comfy-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  const enqueue = await comfyApiRequest({
    proxyUrl: cleanProxy,
    endpoint: '/prompt',
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      prompt: patched.prompt,
      client_id: clientId
    }),
    timeoutMs: 60_000
  });
  if (!enqueue.ok || !enqueue.json || !enqueue.json.prompt_id) {
    throw new Error(
      `Comfy prompt submit failed (${enqueue.status || 'network'}): ${String(enqueue.json?.error || enqueue.json?.message || enqueue.text || enqueue.error || 'unknown error').trim()}`
    );
  }
  const promptId = String(enqueue.json.prompt_id || '').trim();
  if (!promptId) throw new Error('Comfy prompt submit did not return a prompt_id.');
  notify({
    phase: 'prompt-submitted',
    detail: `Prompt submitted to Comfy queue (${promptId}).`,
    promptId,
    meta: {
      promptId,
      promptText: String(promptText || '').trim(),
      audioFileName: String(audioUpload?.name || '').trim(),
      imageFileName: String(imageUpload?.name || '').trim(),
      lengthSeconds: Number(patched?.lengthSeconds || 0) || 0,
      stage1SeedControl: String(patched?.stage1SeedControl || 'random').trim(),
      stage1Seed: String(patched?.stage1Seed || '').trim()
    }
  });

  const startedAt = Date.now();
  let latestRuntimeStats = {};
  const pollComfyRuntimeStats = async () => {
    const probe = await comfyApiRequest({
      proxyUrl: cleanProxy,
      endpoint: '/system_stats',
      method: 'GET',
      timeoutMs: 8_000
    });
    if (!probe.ok || !probe.json || typeof probe.json !== 'object') return latestRuntimeStats;
    const devices = Array.isArray(probe?.json?.devices) ? probe.json.devices : [];
    const gpu = devices.find((d) => String(d?.type || '').trim().toLowerCase() === 'cuda') || devices[0] || {};
    const vramTotal = Number(gpu?.vram_total ?? gpu?.total_vram ?? gpu?.memory_total ?? 0) || 0;
    const vramFree = Number(gpu?.vram_free ?? gpu?.free_vram ?? gpu?.memory_free ?? 0) || 0;
    const vramUsed = Math.max(0, vramTotal - vramFree);
    const ramTotal = Number(probe?.json?.system?.ram_total ?? probe?.json?.ram_total ?? 0) || 0;
    const ramFree = Number(probe?.json?.system?.ram_free ?? probe?.json?.ram_free ?? 0) || 0;
    const ramUsed = Math.max(0, ramTotal - ramFree);
    const processRss = Number(
      probe?.json?.system?.process_rss ??
      probe?.json?.process?.rss ??
      probe?.json?.python?.rss ??
      0
    ) || 0;
    const toGb = (bytes = 0) => (Number(bytes || 0) > 0 ? Number(bytes) / (1024 ** 3) : 0);
    const gpuUsedGb = toGb(vramUsed);
    const gpuTotalGb = toGb(vramTotal);
    const ramUsedGb = toGb(ramUsed);
    const ramTotalGb = toGb(ramTotal);
    const processRssGb = toGb(processRss);
    latestRuntimeStats = {
      gpuUsedGb,
      gpuTotalGb,
      gpuPct: gpuTotalGb > 0 ? Math.max(0, Math.min(100, Math.round((gpuUsedGb / gpuTotalGb) * 100))) : 0,
      ramUsedGb,
      ramTotalGb,
      ramPct: ramTotalGb > 0 ? Math.max(0, Math.min(100, Math.round((ramUsedGb / ramTotalGb) * 100))) : 0,
      processRssGb
    };
    return latestRuntimeStats;
  };
  const stopWsMonitor = createComfyWsMonitor({
    proxyUrl: cleanProxy,
    clientId,
    promptId,
    nodeLabelById,
    nodeMainIdById,
    onEvent: (payload) => notify(payload)
  });
  let latestEntry = null;
  let latestEntryWithOutputs = null;
  let lastStatus = '';
  let pollCount = 0;
  let lastPollEmitAt = 0;
  let lastPollEmitSig = '';
  try {
    while (Date.now() - startedAt < Math.max(20_000, Number(historyTimeoutMs || 0))) {
    pollCount += 1;
    const elapsedSec = Math.max(0, Math.round((Date.now() - startedAt) / 1000));
    let queueRemaining = 0;
    let queueStateLabel = '';
    const queueProbe = await comfyApiRequest({
      proxyUrl: cleanProxy,
      endpoint: '/prompt',
      method: 'GET',
      timeoutMs: 10_000
    });
    if (queueProbe.ok && queueProbe.json && typeof queueProbe.json === 'object') {
      queueRemaining = Number(
        queueProbe?.json?.exec_info?.queue_remaining ??
        queueProbe?.json?.status?.exec_info?.queue_remaining ??
        0
      ) || 0;
    }
    const queueDetailProbe = await comfyApiRequest({
      proxyUrl: cleanProxy,
      endpoint: '/queue',
      method: 'GET',
      timeoutMs: 10_000
    });
    if (queueDetailProbe.ok && queueDetailProbe.json && typeof queueDetailProbe.json === 'object') {
      const running = Array.isArray(queueDetailProbe?.json?.queue_running) ? queueDetailProbe.json.queue_running : [];
      const pending = Array.isArray(queueDetailProbe?.json?.queue_pending) ? queueDetailProbe.json.queue_pending : [];
      const findPromptId = (entry = null) => {
        if (!entry) return '';
        if (Array.isArray(entry)) {
          for (const item of entry) {
            const nested = findPromptId(item);
            if (nested) return nested;
          }
          return '';
        }
        if (typeof entry === 'object') {
          const direct = String(entry?.prompt_id || entry?.promptId || entry?.id || '').trim();
          if (direct) return direct;
          for (const value of Object.values(entry)) {
            const nested = findPromptId(value);
            if (nested) return nested;
          }
          return '';
        }
        const text = String(entry || '').trim();
        if (/^[a-f0-9-]{20,}$/i.test(text)) return text;
        return '';
      };
      const runningPromptIds = running.map((entry) => findPromptId(entry)).filter(Boolean);
      const pendingPromptIds = pending.map((entry) => findPromptId(entry)).filter(Boolean);
      const runningPos = runningPromptIds.findIndex((id) => id === promptId);
      const pendingPos = pendingPromptIds.findIndex((id) => id === promptId);
      if (runningPos >= 0) {
        queueStateLabel = `running now (slot ${runningPos + 1}/${Math.max(1, runningPromptIds.length)})`;
      } else if (pendingPos >= 0) {
        queueStateLabel = `pending in queue (position ${pendingPos + 1}/${Math.max(1, pendingPromptIds.length)})`;
      } else if (runningPromptIds.length || pendingPromptIds.length) {
        queueStateLabel = `queue running ${runningPromptIds.length}, pending ${pendingPromptIds.length}`;
      }
    }
    let progressPct = 0;
    let progressValue = 0;
    let progressMax = 0;
    const progressProbe = await comfyApiRequest({
      proxyUrl: cleanProxy,
      endpoint: '/progress',
      method: 'GET',
      timeoutMs: 8_000
    });
    if (progressProbe.ok && progressProbe.json && typeof progressProbe.json === 'object') {
      const value = Number(progressProbe?.json?.value || 0) || 0;
      const max = Number(progressProbe?.json?.max || 0) || 0;
      const pct = max > 0 ? Math.max(0, Math.min(100, Math.round((value / max) * 100))) : 0;
      progressValue = value;
      progressMax = max;
      progressPct = pct;
    }
    if (pollCount <= 2 || pollCount % 2 === 0) {
      try {
        await pollComfyRuntimeStats();
      } catch (_err) {}
    }
    const history = await comfyApiRequest({
      proxyUrl: cleanProxy,
      endpoint: `/history/${encodeURIComponent(promptId)}`,
      method: 'GET',
      timeoutMs: 20_000
    });
    const pollHints = [];
    if (queueStateLabel) pollHints.push(queueStateLabel);
    if (queueRemaining > 0) pollHints.push(`queue_remaining ${queueRemaining}`);
    if (elapsedSec >= 45 && !queueStateLabel) pollHints.push('still waiting for queue telemetry');
    if (elapsedSec >= 90 && queueRemaining > 0) pollHints.push('likely waiting behind another workflow');
    const pollSig = JSON.stringify({
      queueRemaining,
      queueStateLabel,
      progressPct,
      progressValue,
      progressMax
    });
    const nowMs = Date.now();
    const shouldEmitPoll =
      pollCount <= 3 ||
      pollSig !== lastPollEmitSig ||
      nowMs - lastPollEmitAt >= 15_000;
    if (shouldEmitPoll) {
      lastPollEmitSig = pollSig;
      lastPollEmitAt = nowMs;
      notify({
        phase: 'poll-history',
        detail: `Polling Comfy history (${pollCount})${pollHints.length ? ` • ${pollHints.join(' • ')}` : ''}.`,
        promptId,
        queueRemaining,
        elapsedSec,
        progressPercent: progressPct,
        progressValue,
        progressMax,
        meta: { runtimeStats: { ...latestRuntimeStats } }
      });
    }
    if (history.ok && history.json) {
      const entry = comfyExtractHistoryEntry(history.json, promptId);
      if (entry) {
        latestEntry = entry;
        const statusText = String(entry?.status?.status_str || '').trim().toLowerCase();
        lastStatus = statusText;
        const rawCurrentNode = String(
          entry?.status?.executing?.node ??
          entry?.status?.executing_node ??
          entry?.executing?.node ??
          ''
        ).trim();
        const currentNode = nodeMainIdById.get(rawCurrentNode) || rawCurrentNode;
        const currentNodeLabel = nodeLabelById.get(rawCurrentNode) || nodeLabelById.get(currentNode) || '';
        notify({
          phase: 'executing',
          detail: statusText ? `Comfy status: ${statusText}` : 'Comfy executing workflow...',
          promptId,
          queueRemaining,
          currentNode,
          currentNodeLabel,
          progressPercent: progressPct,
          progressValue,
          progressMax,
          elapsedSec,
          rawStatus: statusText,
          meta: {
            ...(rawCurrentNode && rawCurrentNode !== currentNode ? { rawNodeId: rawCurrentNode } : {}),
            runtimeStats: { ...latestRuntimeStats }
          }
        });
        const completed = entry?.status?.completed === true;
        const hasOutputs = !!(entry?.outputs && typeof entry.outputs === 'object' && Object.keys(entry.outputs).length);
        if (hasOutputs) latestEntryWithOutputs = entry;
        if (hasOutputs && !completed) {
          const partialFiles = collectComfyOutputFiles(entry);
          const partialVideos = partialFiles.filter((file) => /\.(mp4|mov|webm|mkv|avi)$/i.test(String(file?.filename || '')));
          const partialFilesWithUrls = partialFiles.map((file) => ({
            ...file,
            url: buildComfyViewFileUrl(cleanProxy, file)
          }));
          notify({
            phase: 'partial-output',
            detail: `Comfy has produced ${partialVideos.length || partialFiles.length} output file${(partialVideos.length || partialFiles.length) === 1 ? '' : 's'} while the workflow is still running.`,
            promptId,
            queueRemaining,
            currentNode,
            currentNodeLabel,
            progressPercent: progressPct,
            progressValue,
            progressMax,
            elapsedSec,
            rawStatus: statusText,
            meta: {
              partialOutputCount: partialFiles.length,
              partialVideoCount: partialVideos.length,
              partialOutputs: partialFilesWithUrls,
              runtimeStats: { ...latestRuntimeStats }
            }
          });
        }
        if (completed) {
          notify({
            phase: 'completed',
            detail: hasOutputs
              ? 'Comfy reported completion and output files are available.'
              : 'Comfy reported completion, but no output files were listed in history.',
            promptId,
            queueRemaining,
            currentNode,
            currentNodeLabel,
            progressPercent: progressPct,
            progressValue,
            progressMax,
            elapsedSec,
            status: 'done',
            rawStatus: statusText,
            meta: {
              ...(rawCurrentNode && rawCurrentNode !== currentNode ? { rawNodeId: rawCurrentNode } : {}),
              runtimeStats: { ...latestRuntimeStats }
            }
          });
          break;
        }
        if (/error|failed|interrupted|cancel/i.test(statusText)) {
          const failure = extractComfyHistoryFailureMessage(entry, { nodeLabelById, nodeMainIdById });
          notify({
            phase: 'error',
            detail: failure.message,
            promptId,
            queueRemaining,
            currentNode: failure.mainNodeId || currentNode,
            currentNodeLabel: failure.nodeLabel || currentNodeLabel,
            progressPercent: progressPct,
            progressValue,
            progressMax,
            elapsedSec,
            status: 'error',
            rawStatus: statusText,
            meta: {
              error: failure.message,
              rawNodeId: failure.rawNodeId || rawCurrentNode || '',
              runtimeStats: { ...latestRuntimeStats }
            }
          });
          throw new Error(failure.message);
        }
      }
    }
      await new Promise((resolve) => setTimeout(resolve, 2500));
    }
  } finally {
    stopWsMonitor();
  }
  if (!latestEntry) throw new Error('Timed out waiting for Comfy history entry.');
  let files = collectComfyOutputFiles(latestEntry);
  let outputEntry = latestEntry;
  let usedPartialOutputFallback = false;
  if (!files.length && latestEntryWithOutputs) {
    const fallbackFiles = collectComfyOutputFiles(latestEntryWithOutputs);
    if (fallbackFiles.length) {
      files = fallbackFiles;
      outputEntry = latestEntryWithOutputs;
      usedPartialOutputFallback = true;
    }
  }
  if (!files.length) {
    throw new Error(`Comfy completed but no output files were found in history (status: ${lastStatus || 'unknown'}).`);
  }
  const filesWithUrls = files.map((file) => ({
    ...file,
    url: buildComfyViewFileUrl(cleanProxy, file)
  }));
  let preferredVideo = null;
  let preferredNonVideo = null;
  let outputSelectionReason = 'fallback-first-video';
  const isVideoOutput = (file = null) => /\.(mp4|mov|webm|mkv|avi)$/i.test(String(file?.filename || ''));
  const allVideos = filesWithUrls.filter(isVideoOutput);
  const cleanPreferredOutputNodeId = String(preferredOutputNodeId || '').trim();
  if (cleanPreferredOutputNodeId && outputEntry?.outputs && typeof outputEntry.outputs === 'object') {
    const preferredNodeOutputs = collectComfyOutputFiles(outputEntry.outputs[cleanPreferredOutputNodeId]);
    const preferredMapped = preferredNodeOutputs
      .map((file) => filesWithUrls.find((item) => item.filename === file.filename && item.subfolder === file.subfolder && item.type === file.type))
      .filter(Boolean);
    const preferredVideos = preferredMapped.filter(isVideoOutput);
    if (preferredVideos.length) {
      preferredVideo = preferredVideos[preferredVideos.length - 1] || null;
      outputSelectionReason = `preferred-node:${cleanPreferredOutputNodeId}`;
    } else if (preferredMapped.length) {
      preferredNonVideo = preferredMapped[preferredMapped.length - 1] || null;
      outputSelectionReason = `preferred-node-nonvideo:${cleanPreferredOutputNodeId}`;
    }
  }
  const stage2NodeId = String(patched?.patchedNodeIds?.stage2VideoNodeId || '').trim();
  if (!preferredVideo && stage2NodeId && outputEntry?.outputs && typeof outputEntry.outputs === 'object') {
    const stage2Files = collectComfyOutputFiles(outputEntry.outputs[stage2NodeId]);
    const mappedStage2 = stage2Files
      .map((file) => filesWithUrls.find((item) => item.filename === file.filename && item.subfolder === file.subfolder && item.type === file.type))
      .filter(Boolean);
    const stage2Videos = mappedStage2.filter(isVideoOutput);
    if (stage2Videos.length) {
      const scored = stage2Videos
        .map((file, idx) => {
          const name = String(file?.filename || '').trim().toLowerCase();
          let score = idx;
          if (/final|stage[\s_-]*2|output/i.test(name)) score += 100;
          return { file, score };
        })
        .sort((a, b) => b.score - a.score);
      preferredVideo = scored[0]?.file || null;
      outputSelectionReason = 'stage2-node-video';
    } else if (mappedStage2.length) {
      preferredNonVideo = preferredNonVideo || mappedStage2[mappedStage2.length - 1] || null;
      outputSelectionReason = 'stage2-node-nonvideo-last';
    }
  }
  if (!preferredVideo) {
    preferredVideo = allVideos[allVideos.length - 1] || preferredNonVideo || filesWithUrls[0];
    outputSelectionReason = allVideos.length ? 'last-video-in-history' : outputSelectionReason || 'first-output-in-history';
  }
  return {
    promptId,
    segmentIndex: Number(segmentIndex || 1) || 1,
    segmentTotal: Number(segmentTotal || 1) || 1,
    lengthSeconds: patched.lengthSeconds,
    patchedNodeIds: patched.patchedNodeIds,
    patchedLengthTargets: patched.patchedLengthTargets || [],
    lengthPatchFlags: patched.lengthPatchFlags || {},
    workflowNodes,
    submittedInputs: {
      audioFileName: String(audioUpload?.name || '').trim(),
      imageFileName: String(imageUpload?.name || '').trim(),
      promptText: String(promptText || '').trim(),
      audioInputDurationSec: patched.lengthSeconds,
      stage1LengthInSeconds: patched.lengthSeconds,
      trimAudioVideoLength: patched.lengthSeconds,
      rawAudioDurationSec: Number(segment?.rawDurationSec || 0) || 0,
      leadingSilenceSec: Math.max(0, Math.min(4, Number(segment?.leadingSilenceSec ?? 0) || 0)),
      stage1SeedControl: String(patched?.stage1SeedControl || 'random').trim(),
      stage1Seed: String(patched?.stage1Seed || '').trim(),
      stage1SeedTargets: Array.isArray(patched?.stage1SeedValuePatch?.patches)
        ? patched.stage1SeedValuePatch.patches.map((entry) => ({
            nodeId: String(entry?.nodeId || '').trim(),
            title: String(entry?.title || '').trim(),
            classType: String(entry?.classType || '').trim(),
            key: String(entry?.key || '').trim(),
            value: entry?.value
          }))
        : []
    },
    outputSelection: {
      reason: outputSelectionReason,
      preferredOutputNodeId: cleanPreferredOutputNodeId,
      stage2NodeId,
      selectedFilename: String(preferredVideo?.filename || '').trim(),
      allOutputCount: filesWithUrls.length,
      usedPartialOutputFallback
    },
    files: filesWithUrls,
    primaryFile: preferredVideo
  };
};

const setComfyProgress = ({ podStatus = '', statusDetail = '', patch = {} } = {}) =>
  saveRunpodComfyState({
    ...(patch && typeof patch === 'object' ? patch : {}),
    ...(podStatus ? { podStatus } : {}),
    ...(statusDetail ? { statusDetail } : {})
  });

const connectRunpodComfy = async (payload = {}) => {
  assertRunpodComfyConnectNotAborted();
  const env = getRunpodComfyEnv(payload);
  if (!env.apiKey) throw new Error('RUNPOD_API_KEY is missing.');
  await stopComfyTunnel();
  const connectRunId = `run-${new Date().toISOString()}`;
  let comfyChecksState = createDefaultComfyChecks();
  setComfyProgress({
    podStatus: 'starting',
    statusDetail: `Starting new Comfy connect session (${connectRunId}).`,
    patch: { lastError: '', comfyChecks: comfyChecksState, migrationReport: null, remoteTerminalIo: [] }
  });
  setComfyProgress({ podStatus: 'starting', statusDetail: 'Validating RunPod API key and account access...' });
  try {
    await runpodGraphqlRequest(
      env.apiKey,
      `
query ContentStudioRunpodAuthProbe {
  myself {
    id
  }
}
`,
      {}
    );
  } catch (err) {
    const msg = String(err?.message || 'RunPod auth failed.').trim() || 'RunPod auth failed.';
    if (/401|403|unauthori|forbidden|invalid/i.test(msg)) {
      throw new Error(
        `${msg} Your RunPod key likely lacks required API permissions for GraphQL/Pods. Create a new key in RunPod Settings > API Keys with full Runpod API access, then retry.`
      );
    }
    throw err;
  }
  let state = loadRunpodComfyState();
  let podId = String(state.podId || env.podId || '').trim();
  setComfyProgress({ podStatus: 'starting', statusDetail: 'Selecting most recent pod...' });
  try {
    const newest = await getMostRecentPodSnapshot(env.apiKey);
    if (newest?.id) {
      podId = String(newest.id || '').trim();
    }
  } catch (_err) {}
  setComfyProgress({ podStatus: 'starting', statusDetail: podId ? `Loading pod ${podId}...` : 'Selecting most recent pod...' });
  let pod = podId ? await findPodSnapshotById(env.apiKey, podId) : null;
  if (!podId) {
    throw new Error('No pod could be selected from your RunPod account. Create or start a pod first.');
  }
  if (!pod && env.podId && env.podId !== podId) {
    podId = env.podId;
    pod = await findPodSnapshotById(env.apiKey, podId);
  }
  if (!pod) {
    const recent = await getMostRecentPodSnapshot(env.apiKey);
    if (recent?.id) {
      pod = recent;
      podId = String(recent.id || '').trim();
      saveRunpodComfyState({
        podId,
        proxyUrl: buildComfyProxyUrl(podId, env.comfyPort),
        templateId: String(recent.templateId || '').trim(),
        networkVolumeId: String(recent.networkVolumeId || '').trim(),
        gpuTypeId: String(recent.gpuTypeId || '').trim(),
        dataCenterId: String(recent.dataCenterId || '').trim(),
        lastError: ''
      });
    }
  }
  if (!podId || !pod) {
    setComfyProgress({ podStatus: 'migrating', statusDetail: 'No reusable pod found. Creating a new pod with your existing /workspace volume...' });
    const resolved = await resolveComfyDeployConfig(env, pod);
    if (!resolved.templateId || !resolved.networkVolumeId || !resolved.gpuTypeId) {
      throw new Error('Could not prepare a pod automatically. Use the pod list controls to start a pod, then retry.');
    }
    env.templateId = resolved.templateId;
    env.networkVolumeId = resolved.networkVolumeId;
    env.gpuTypeId = resolved.gpuTypeId;
    if (!env.dataCenterId) env.dataCenterId = resolved.dataCenterId;
    setComfyProgress({ podStatus: 'migrating', statusDetail: 'Creating replacement pod (same template, volume, GPU)...', patch: { lastError: '' } });
    pod = await createComfyPod(env);
    podId = String(pod.id || '').trim();
    saveRunpodComfyState({
      podId,
      proxyUrl: buildComfyProxyUrl(podId, env.comfyPort),
      templateId: env.templateId,
      networkVolumeId: env.networkVolumeId,
      gpuTypeId: env.gpuTypeId,
      dataCenterId: env.dataCenterId,
      podStatus: 'starting',
      lastStartedTime: Date.now(),
      lastError: ''
    });
  } else if (isRunpodPodRunning(pod)) {
    const quickProxyUrl = buildComfyProxyUrl(podId, env.comfyPort);
    if (quickProxyUrl) {
      setComfyProgress({ podStatus: 'waiting for comfyui', statusDetail: `Pod already running. Quick health check at ${quickProxyUrl}...` });
      const quickProbe = await runpodProbeUrl(quickProxyUrl, { timeoutMs: 6000 });
      if (quickProbe.success && Number(quickProbe.status || 0) === 200) {
        state = saveRunpodComfyState({
          podId,
          proxyUrl: quickProxyUrl,
          podStatus: 'ready',
          statusDetail: 'ComfyUI is already reachable. Loading embedded UI...',
          lastError: ''
        });
        const ssh = buildRunpodSshMeta({ pod, sshKeyPath: env.sshKeyPath });
        const runtimePorts = getRunpodPodRuntimePorts(pod);
        return {
          podId,
          proxyUrl: quickProxyUrl,
          status: state.podStatus,
          statusDetail: String(state.statusDetail || '').trim(),
          podName: String(pod?.name || '').trim(),
          runpodStatus: String(pod?.desiredStatus || '').trim(),
          runtimePorts,
          ssh,
          comfyPort: Number(env.comfyPort || 8188) || 8188,
          comfyUrl: quickProxyUrl,
          tunnelWarning: '',
          migrationReport: state.migrationReport || null,
          remoteTerminalIo: Array.isArray(state.remoteTerminalIo) ? state.remoteTerminalIo : [],
          comfyChecks: normalizeComfyChecks(state.comfyChecks)
        };
      }
    }
  } else if (!isRunpodPodRunning(pod)) {
    setComfyProgress({ podStatus: 'starting', statusDetail: `Starting pod ${podId}...`, patch: { podId, lastError: '' } });
    try {
      const resumed = await runpodGraphqlRequest(env.apiKey, RUNPOD_START_POD_MUTATION, { podId, gpuCount: 1 });
      pod = normalizeRunpodPod(resumed?.podResume || pod);
    } catch (err) {
      if (!isRunpodCapacityError(err?.message || '')) throw err;
      setComfyProgress({
        podStatus: 'migrating',
        statusDetail: `GPU unavailable for ${podId}. Starting RunPod native pod migration...`,
        patch: { lastError: '' }
      });
      try {
        const migrated = await migrateRunpodPodNatively({
          apiKey: env.apiKey,
          sourcePodId: podId,
          timeoutMs: 10 * 60_000,
          onProgress: (progress) => {
            const statusLine = String(progress?.statusLine || '').trim();
            if (statusLine) {
              setComfyProgress({
                podStatus: 'migrating',
                statusDetail: statusLine,
                patch: { migrationReport: progress || null }
              });
            }
          }
        });
        pod = normalizeRunpodPod(migrated?.pod || null);
        if (!pod?.id) throw new Error('RunPod native migration completed without a target pod.');
        const oldPodId = podId;
        podId = String(pod.id || '').trim();
        env.templateId = String(pod.templateId || env.templateId || '').trim();
        env.networkVolumeId = String(pod.networkVolumeId || env.networkVolumeId || '').trim();
        env.gpuTypeId = String(pod.gpuTypeId || env.gpuTypeId || '').trim();
        env.dataCenterId = String(pod.dataCenterId || env.dataCenterId || '').trim();
        setComfyProgress({
          podStatus: 'migrating',
          statusDetail: `RunPod native migration completed: ${oldPodId} -> ${podId}. Waiting for the migrated pod startup ports...`,
          patch: { migrationReport: migrated?.migration || null }
        });
      } catch (nativeMigrationErr) {
        if (!shouldUseRestFallbackMigration()) {
          const migrationMessage = buildRunpodNativeMigrationMessage(
            `${String(err?.message || '').trim()} ${String(nativeMigrationErr?.message || '').trim()}`.trim()
          );
          setComfyProgress({
            podStatus: 'failed',
            statusDetail: 'RunPod native migration failed.',
            patch: { podId, lastError: migrationMessage }
          });
          throw new Error(migrationMessage);
        }
        setComfyProgress({
          podStatus: 'migrating',
          statusDetail: `RunPod native migration failed (${String(nativeMigrationErr?.message || 'unknown error').trim()}). Trying REST recreate fallback because RUNPOD_COMFY_ALLOW_RECREATE_MIGRATION=1...`,
          patch: { lastError: '' }
        });
        try {
          const migrated = await createMigratedPodFromSource({
            apiKey: env.apiKey,
            sourcePodId: podId,
            comfyPort: env.comfyPort,
            preferredDataCenterId: env.dataCenterId
          });
          pod = normalizeRunpodPod(migrated?.pod || null);
          if (!pod?.id) throw new Error('RunPod did not return migrated pod details.');
          podId = String(pod.id || '').trim();
          env.templateId = String(migrated?.config?.templateId || pod?.templateId || '').trim();
          env.networkVolumeId = String(migrated?.config?.networkVolumeId || pod?.networkVolumeId || '').trim();
          env.gpuTypeId = String(migrated?.config?.gpuTypeId || pod?.gpuTypeId || '').trim();
          if (!env.dataCenterId) env.dataCenterId = String(migrated?.config?.dataCenterId || pod?.dataCenterId || '').trim();
          const migratedFrom = String(migrated?.parity?.sourcePodId || '').trim();
          const migratedTo = String(migrated?.parity?.newPodId || podId).trim();
          setComfyProgress({
            podStatus: 'migrating',
            statusDetail: `REST fallback created replacement pod ${migratedTo} from ${migratedFrom || 'previous pod'} with copied template, /workspace volume, GPU, startup config, and ports.`,
            patch: { migrationReport: migrated?.parity || null }
          });
        } catch (_migrateErr) {
          const resolved = await resolveComfyDeployConfig(env, pod);
          env.templateId = resolved.templateId;
          env.networkVolumeId = resolved.networkVolumeId;
          env.gpuTypeId = resolved.gpuTypeId;
          if (!env.dataCenterId) env.dataCenterId = resolved.dataCenterId;
          if (!env.templateId || !env.networkVolumeId || !env.gpuTypeId) {
            throw new Error('Could not prepare a fallback pod automatically. Start a pod manually from the list, then retry.');
          }
          pod = await createComfyPod(env);
          podId = String(pod.id || '').trim();
        }
      }
      saveRunpodComfyState({
        podId,
        proxyUrl: buildComfyProxyUrl(podId, env.comfyPort),
        templateId: env.templateId,
        networkVolumeId: env.networkVolumeId,
        gpuTypeId: env.gpuTypeId,
        dataCenterId: env.dataCenterId,
        podStatus: 'starting',
        lastStartedTime: Date.now(),
        lastError: ''
      });
    }
  }
  saveRunpodComfyState({
    podId,
    proxyUrl: buildComfyProxyUrl(podId, env.comfyPort),
    templateId: String(env.templateId || pod?.templateId || '').trim(),
    networkVolumeId: String(env.networkVolumeId || pod?.networkVolumeId || '').trim(),
    gpuTypeId: String(env.gpuTypeId || pod?.gpuTypeId || '').trim(),
    dataCenterId: String(env.dataCenterId || pod?.dataCenterId || '').trim(),
    podStatus: 'starting',
    lastStartedTime: Date.now(),
    lastError: ''
  });
  const startWait = Date.now();
  const runTimeoutMs = 8 * 60_000;
  let runningPodSnapshot = pod;
  setComfyProgress({ podStatus: 'starting', statusDetail: `Waiting for pod ${podId} to enter running state...` });
  let lastRunpodState = '';
  let lastRunpodLogAt = 0;
  while (Date.now() - startWait < runTimeoutMs) {
    assertRunpodComfyConnectNotAborted();
    const snapshot = await findPodSnapshotById(env.apiKey, podId);
    const runpodState = String(snapshot?.desiredStatus || '').trim() || 'unknown';
    const now = Date.now();
    if (runpodState !== lastRunpodState || now - lastRunpodLogAt >= 12_000) {
      const elapsedSec = Math.max(0, Math.round((now - startWait) / 1000));
      setComfyProgress({
        podStatus: 'starting',
        statusDetail: `Waiting for pod ${podId} to run... current RunPod state: ${runpodState} (${elapsedSec}s)`
      });
      lastRunpodState = runpodState;
      lastRunpodLogAt = now;
    }
    if (snapshot && isRunpodPodRunning(snapshot)) {
      runningPodSnapshot = snapshot;
      break;
    }
    await new Promise((resolve) => setTimeout(resolve, 1500));
  }
  if (!runningPodSnapshot || !isRunpodPodRunning(runningPodSnapshot)) {
    const latestSnapshot = (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || pod || null;
    const latestState = String(latestSnapshot?.desiredStatus || latestSnapshot?.status || lastRunpodState || 'unknown').trim() || 'unknown';
    const message =
      `RunPod pod ${podId} did not become RUNNING within ${Math.round(runTimeoutMs / 60_000)} minutes. ` +
      `Current RunPod state: ${latestState}. If it stays INSTALLING/INITIALIZING in the RunPod dashboard, the container/template startup is stuck before ComfyUI can be launched. Stop the pod and retry, or migrate/recreate the pod with the same volume/template.`;
    saveRunpodComfyState({
      podId,
      proxyUrl: buildComfyProxyUrl(podId, env.comfyPort),
      podStatus: 'failed',
      statusDetail: 'RunPod pod did not finish starting.',
      lastError: message
    });
    throw new Error(message);
  }
  const proxyUrl = buildComfyProxyUrl(podId, env.comfyPort);
  let comfyUrl = proxyUrl;
  let tunnelWarning = '';
  let bootstrapPortStates = [];
  setComfyProgress({
    podStatus: 'starting',
    statusDetail: 'Pod is running. Fast path: checking ComfyUI, then launching over SSH if needed...'
  });
  setComfyProgress({ podStatus: 'launching comfyui', statusDetail: `Checking ComfyUI endpoint at ${proxyUrl}...` });
  const waitForComfyReady = async ({ timeoutMs = 60_000 } = {}) => {
    const startedAt = Date.now();
    const abnormalWaitMs = 5 * 60_000;
    let lastStatus = 0;
    let lastHealthLogAt = 0;
    while (Date.now() - startedAt < Math.max(1_500, Number(timeoutMs || 60_000))) {
      assertRunpodComfyConnectNotAborted();
      const probePrimary = await runpodProbeUrl(comfyUrl, { timeoutMs: 1200 });
      const primaryStatus = Number(probePrimary?.status || 0) || 0;
      if (probePrimary.success && primaryStatus === 200) return { ready: true, lastStatus: primaryStatus, readyUrl: comfyUrl, readyVia: 'primary' };
      const probeProxy = comfyUrl === proxyUrl ? probePrimary : await runpodProbeUrl(proxyUrl, { timeoutMs: 1200 });
      lastStatus = Number(probeProxy?.status || 0) || primaryStatus;
      if (probeProxy.success && Number(probeProxy.status || 0) === 200) {
        return {
          ready: true,
          lastStatus: Number(probeProxy.status || 0) || 200,
          readyUrl: proxyUrl,
          readyVia: 'proxy'
        };
      }
      const now = Date.now();
      if (now - lastHealthLogAt >= 3000) {
        const elapsedSec = Math.max(0, Math.round((now - startedAt) / 1000));
        const abnormal = now - startedAt >= abnormalWaitMs;
        setComfyProgress({
          podStatus: 'waiting for comfyui',
          statusDetail: abnormal
            ? `Abnormal wait: ComfyUI still has not returned HTTP 200 after ${elapsedSec}s. Last local/proxy HTTP status: ${lastStatus || 'no response'}. Diagnostics and fallback checks will run before this can wait indefinitely.`
            : `Comfy health check pending... local/proxy HTTP status: ${lastStatus || 'no response'} (${elapsedSec}s)`
        });
        lastHealthLogAt = now;
      }
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
    return { ready: false, lastStatus, readyUrl: '', readyVia: '' };
  };
  const comfyVramMode = normalizeComfyVramMode(env.comfyVramMode);

  // First, trust the pod/template startup process before forcing a remote SSH relaunch.
  setComfyProgress({ podStatus: 'waiting for comfyui', statusDetail: `Waiting for ComfyUI health check (URL: ${comfyUrl || proxyUrl})...`, patch: { proxyUrl, lastError: '' } });
  const initialHealth = await waitForComfyReady({ timeoutMs: 2_000 });
  if (initialHealth.ready && !env.forceRelaunch) {
    if (initialHealth.readyUrl) comfyUrl = initialHealth.readyUrl;
    const finalSnapshot = (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null;
    const ssh = buildRunpodSshMeta({ pod: finalSnapshot, sshKeyPath: env.sshKeyPath });
    const runtimePorts = getRunpodPodRuntimePorts(finalSnapshot);
    state = saveRunpodComfyState({
      podId,
      proxyUrl,
      podStatus: 'ready',
      statusDetail: 'ComfyUI is reachable. Loading embedded UI...',
      lastError: '',
      comfyVramMode
    });
    return {
      podId,
      proxyUrl,
      status: state.podStatus,
      statusDetail: String(state.statusDetail || '').trim(),
      podName: String(finalSnapshot?.name || '').trim(),
      runpodStatus: String(finalSnapshot?.desiredStatus || '').trim(),
      runtimePorts,
      ssh,
      comfyPort: Number(env.comfyPort || 8188) || 8188,
      comfyUrl,
      tunnelWarning,
      portStates: bootstrapPortStates,
      migrationReport: state.migrationReport || null,
      comfyVramMode,
      remoteTerminalIo: Array.isArray(state.remoteTerminalIo) ? state.remoteTerminalIo : [],
      comfyChecks: normalizeComfyChecks(state.comfyChecks)
    };
  } else if (initialHealth.ready && env.forceRelaunch) {
    setComfyProgress({
      podStatus: 'launching comfyui',
      statusDetail: `ComfyUI is already reachable, but manual connect requested a relaunch using ${comfyVramMode} VRAM mode.`
    });
  }

  setComfyProgress({
    podStatus: 'waiting for comfyui',
    statusDetail: 'Taking a quick RunPod port snapshot before SSH launch...',
    patch: { proxyUrl, lastError: '' }
  });
  const bootstrapReady = await waitForRunpodComfyBootstrap({
    apiKey: env.apiKey,
    podId,
    comfyPort: env.comfyPort,
    timeoutMs: 8_000,
    onProgress: ({ snapshot = null, portStates = [], detail = '' } = {}) => {
      if (snapshot && isRunpodPodRunning(snapshot)) runningPodSnapshot = snapshot;
      bootstrapPortStates = Array.isArray(portStates) ? portStates : bootstrapPortStates;
      setComfyProgress({
        podStatus: 'waiting for comfyui',
        statusDetail: String(detail || 'Checking RunPod ports before SSH launch...').trim(),
        patch: { proxyUrl, lastError: '' }
      });
    }
  });
  bootstrapPortStates = Array.isArray(bootstrapReady?.portStates) ? bootstrapReady.portStates : bootstrapPortStates;
  if (bootstrapReady?.snapshot && isRunpodPodRunning(bootstrapReady.snapshot)) {
    runningPodSnapshot = bootstrapReady.snapshot;
  }
  const bootComfyState = bootstrapPortStates.find((entry) => Number(entry?.port || 0) === Number(env.comfyPort || 8188));
  if (Number(bootComfyState?.status || 0) === 200 && !env.forceRelaunch) {
    comfyUrl = String(bootComfyState?.url || proxyUrl).trim() || proxyUrl;
    const finalSnapshot = bootstrapReady?.snapshot || (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null;
    const ssh = buildRunpodSshMeta({ pod: finalSnapshot, sshKeyPath: env.sshKeyPath });
    const runtimePorts = getRunpodPodRuntimePorts(finalSnapshot);
    state = saveRunpodComfyState({
      podId,
      proxyUrl,
      podStatus: 'ready',
      statusDetail: 'ComfyUI is reachable. Loading embedded UI...',
      lastError: ''
    });
    return {
      podId,
      proxyUrl,
      status: state.podStatus,
      statusDetail: String(state.statusDetail || '').trim(),
      podName: String(finalSnapshot?.name || '').trim(),
      runpodStatus: String(finalSnapshot?.desiredStatus || '').trim(),
      runtimePorts,
      ssh,
      comfyPort: Number(env.comfyPort || 8188) || 8188,
      comfyUrl,
      tunnelWarning,
      portStates: bootstrapPortStates,
      migrationReport: state.migrationReport || null,
      comfyVramMode: normalizeComfyVramMode(env.comfyVramMode),
      remoteTerminalIo: Array.isArray(state.remoteTerminalIo) ? state.remoteTerminalIo : [],
      comfyChecks: normalizeComfyChecks(state.comfyChecks)
    };
  } else if (Number(bootComfyState?.status || 0) === 200 && env.forceRelaunch) {
    setComfyProgress({
      podStatus: 'launching comfyui',
      statusDetail: `ComfyUI is already reachable, but manual connect requested a relaunch using ${normalizeComfyVramMode(env.comfyVramMode)} VRAM mode.`
    });
  }

  setComfyProgress({
    podStatus: 'launching comfyui',
    statusDetail: `ComfyUI not ready yet. Running remote launch command now (${comfyVramMode} VRAM mode)...`,
    patch: { proxyUrl, lastError: '', comfyVramMode }
  });
  setComfyProgress({
    podStatus: 'launching comfyui',
    statusDetail: 'Preflight: verifying SSH-over-TCP access and /workspace ComfyUI paths...'
  });
  let launchSafeModeFirst = !!state.safeModeRequired || /safe mode|custom nodes disabled/i.test(String(state.statusDetail || state.lastLaunchMode || ''));
  const preflightSnapshot = ((await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null);
  const preflightPod = (await hydratePodForSsh(env.apiKey, preflightSnapshot)) || preflightSnapshot;
  let sshPreflightBlockedLaunch = false;
  let sshPreflightError = '';
  let sshPreflightResult = null;
  try {
    sshPreflightResult = await runComfySshPreflightChecks({
      pod: preflightPod,
      sshKeyPath: env.sshKeyPath,
      timeoutMs: 20_000,
      apiKey: env.apiKey,
      fast: true,
      onProgress: (event = null) => {
        const payloadEvent = event && typeof event === 'object' ? event : { message: String(event || '').trim() };
        const line = String(payloadEvent?.message || '').trim();
        if (!line) return;
        const step = String(payloadEvent?.step || '').trim();
        const status = String(payloadEvent?.status || '').trim() || 'running';
        if (step && COMFY_CHECK_IDS.includes(step)) {
          comfyChecksState = withComfyCheck(comfyChecksState, step, status, line);
        }
        setComfyProgress({
          podStatus: 'launching comfyui',
          statusDetail: line,
          patch: { comfyChecks: comfyChecksState }
        });
      }
    });
    setComfyProgress({
      podStatus: 'launching comfyui',
      statusDetail: 'SSH auth verified. Remote launch can run commands on the pod.',
      patch: {
        sshAuth: {
          status: 'passed',
          message: `SSH auth verified using ${path.basename(String(sshPreflightResult?.keyPath || env.sshKeyPath || '~/.ssh/id_ed25519'))}.`,
          keyPath: String(sshPreflightResult?.keyPath || env.sshKeyPath || '').trim(),
          mode: String(sshPreflightResult?.sshMode || '').trim(),
          checkedAt: Date.now()
        },
        comfyChecks: comfyChecksState
      }
    });
  } catch (preflightErr) {
    sshPreflightError = String(preflightErr?.message || 'SSH preflight failed.').trim() || 'SSH preflight failed.';
    const keyPath = path.resolve(expandHomePath(String(env.sshKeyPath || '').trim() || '~/.ssh/id_ed25519'));
    const publicKeyDenied = /permission denied \(publickey\)/i.test(sshPreflightError);
    if (publicKeyDenied) {
      comfyChecksState = withComfyCheck(
        comfyChecksState,
        'ssh_auth',
        'failed',
        `RunPod rejected ${path.basename(keyPath)}. Add the matching public key to RunPod or change the private key path.`
      );
      setComfyProgress({
        podStatus: 'failed',
        statusDetail: 'SSH authentication failed. RunPod rejected the configured private key.',
        patch: {
          comfyChecks: comfyChecksState,
          sshAuth: {
            status: 'failed',
            message: sshPreflightError,
            keyPath,
            mode: 'unknown',
            checkedAt: Date.now()
          },
          lastError: sshPreflightError
        }
      });
      throw preflightErr;
    }
    if (!isRecoverableComfySshPreflightError(sshPreflightError)) {
      throw preflightErr;
    }
    sshPreflightBlockedLaunch = true;
    setComfyProgress({
      podStatus: 'waiting for comfyui',
      statusDetail: `SSH preflight unavailable. Waiting for template startup on ${comfyUrl || proxyUrl} instead...`,
      patch: {
        comfyChecks: comfyChecksState,
        sshAuth: {
          status: 'failed',
          message: sshPreflightError,
          keyPath,
          mode: 'unknown',
          checkedAt: Date.now()
        },
        lastError: sshPreflightError
      }
    });
    const delayedHealth = await waitForComfyReady({ timeoutMs: 60_000 });
    if (delayedHealth.ready) {
      if (delayedHealth.readyUrl) comfyUrl = delayedHealth.readyUrl;
      const finalSnapshot = (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null;
      const ssh = buildRunpodSshMeta({ pod: finalSnapshot, sshKeyPath: env.sshKeyPath });
      const runtimePorts = getRunpodPodRuntimePorts(finalSnapshot);
      state = saveRunpodComfyState({
        podId,
        proxyUrl,
        podStatus: 'ready',
        statusDetail: 'ComfyUI is reachable. Loading embedded UI...',
        lastError: ''
      });
      return {
        podId,
        proxyUrl,
        status: state.podStatus,
        statusDetail: String(state.statusDetail || '').trim(),
        podName: String(finalSnapshot?.name || '').trim(),
        runpodStatus: String(finalSnapshot?.desiredStatus || '').trim(),
        runtimePorts,
        ssh,
        comfyPort: Number(env.comfyPort || 8188) || 8188,
        comfyUrl,
        tunnelWarning,
        portStates: bootstrapPortStates,
        migrationReport: state.migrationReport || null,
        remoteTerminalIo: Array.isArray(state.remoteTerminalIo) ? state.remoteTerminalIo : [],
        comfyChecks: normalizeComfyChecks(state.comfyChecks)
      };
    }
  }
  if (!sshPreflightBlockedLaunch) {
    const existingDiag = await collectComfyLocalDiagnostics({
      apiKey: env.apiKey,
      pod: (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null,
      podId,
      sshKeyPath: env.sshKeyPath,
      comfyPort: env.comfyPort,
      tailLines: 80
    });
    if (existingDiag?.localHttpReady && !env.forceRelaunch) {
      try {
        const tunnel = await ensureComfyTunnel({
          pod: existingDiag.pod || ((await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null),
          sshKeyPath: env.sshKeyPath,
          comfyPort: env.comfyPort
        });
        if (tunnel?.localUrl) {
          comfyUrl = String(tunnel.localUrl || '').trim() || comfyUrl;
          tunnelWarning = `Existing ComfyUI is healthy locally; using local SSH tunnel (${comfyUrl}).`;
        }
      } catch (_tunnelErr) {}
      const finalSnapshot = (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null;
      const ssh = buildRunpodSshMeta({ pod: finalSnapshot, sshKeyPath: env.sshKeyPath });
      const runtimePorts = getRunpodPodRuntimePorts(finalSnapshot);
      state = saveRunpodComfyState({
        podId,
        proxyUrl,
        podStatus: 'ready',
        statusDetail: 'Existing ComfyUI process is reachable. Loading embedded UI...',
        lastError: '',
        safeModeRequired: !!existingDiag.safeModeProcess || !!state.safeModeRequired,
        lastLaunchMode: existingDiag.safeModeProcess ? 'safe' : state.lastLaunchMode
      });
      return {
        podId,
        proxyUrl,
        status: state.podStatus,
        statusDetail: String(state.statusDetail || '').trim(),
        podName: String(finalSnapshot?.name || '').trim(),
        runpodStatus: String(finalSnapshot?.desiredStatus || '').trim(),
        runtimePorts,
        ssh,
        comfyPort: Number(env.comfyPort || 8188) || 8188,
        comfyUrl,
        tunnelWarning,
        portStates: bootstrapPortStates,
        migrationReport: state.migrationReport || null,
        comfyVramMode: normalizeComfyVramMode(env.comfyVramMode),
        remoteTerminalIo: Array.isArray(state.remoteTerminalIo) ? state.remoteTerminalIo : [],
        comfyChecks: normalizeComfyChecks(state.comfyChecks)
      };
    }
    if (existingDiag?.safeModeProcess && !env.forceRelaunch) {
      launchSafeModeFirst = true;
      setComfyProgress({
        podStatus: 'waiting for comfyui',
        statusDetail: `Existing safe-mode ComfyUI process is still starting (${existingDiag.mainState || 'unknown'}/${existingDiag.mainWchan || 'unknown'}). Waiting instead of killing it...`,
        patch: { safeModeRequired: true, lastLaunchMode: 'safe', lastError: '' }
      });
      const existingSafeHealth = await waitForComfyReady({ timeoutMs: 8 * 60_000 });
      if (existingSafeHealth.ready) {
        if (existingSafeHealth.readyUrl) comfyUrl = existingSafeHealth.readyUrl;
        const finalSnapshot = (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null;
        const ssh = buildRunpodSshMeta({ pod: finalSnapshot, sshKeyPath: env.sshKeyPath });
        const runtimePorts = getRunpodPodRuntimePorts(finalSnapshot);
        state = saveRunpodComfyState({
          podId,
          proxyUrl,
          podStatus: 'ready',
          statusDetail: 'Safe-mode ComfyUI is reachable. Loading embedded UI...',
          lastError: '',
          safeModeRequired: true,
          lastLaunchMode: 'safe'
        });
        return {
          podId,
          proxyUrl,
          status: state.podStatus,
          statusDetail: String(state.statusDetail || '').trim(),
          podName: String(finalSnapshot?.name || '').trim(),
          runpodStatus: String(finalSnapshot?.desiredStatus || '').trim(),
          runtimePorts,
          ssh,
          comfyPort: Number(env.comfyPort || 8188) || 8188,
          comfyUrl,
          tunnelWarning: 'Reused existing safe-mode ComfyUI process.',
          portStates: bootstrapPortStates,
          migrationReport: state.migrationReport || null,
          comfyVramMode: normalizeComfyVramMode(env.comfyVramMode),
          remoteTerminalIo: Array.isArray(state.remoteTerminalIo) ? state.remoteTerminalIo : [],
          comfyChecks: normalizeComfyChecks(state.comfyChecks)
        };
      }
    }
  }
  if (sshPreflightBlockedLaunch) {
    const waitMsg = `ComfyUI not reachable after extended template startup wait. SSH preflight also failed: ${sshPreflightError}. Template startup may not have launched ComfyUI, or SSH/TCP 22/proxy SSH is still unavailable.`;
    saveRunpodComfyState({
      podId,
      proxyUrl,
      podStatus: 'failed',
      statusDetail: 'ComfyUI connection failed.',
      lastError: waitMsg,
      comfyChecks: comfyChecksState
    });
    throw new Error(waitMsg);
  }
  let launchError = '';
  const launchStart = Date.now();
  const launchTimeoutMs = 35_000;
  let launchAttempts = 0;
  while (Date.now() - launchStart < launchTimeoutMs) {
    try {
      assertRunpodComfyConnectNotAborted();
      launchAttempts += 1;
      const elapsedSec = Math.max(0, Math.round((Date.now() - launchStart) / 1000));
      comfyChecksState = withComfyCheck(comfyChecksState, 'launch_handoff', 'running', `Launch attempt ${launchAttempts} in progress...`);
      setComfyProgress({
        podStatus: 'launching comfyui',
        statusDetail: `Running remote ComfyUI launch command (attempt ${launchAttempts}, ${elapsedSec}s)...`,
        patch: { comfyChecks: comfyChecksState }
      });
      const latest = (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot;
      const sshPod = (await hydratePodForSsh(env.apiKey, latest)) || latest;
      const launchCommand = buildComfyLaunchCommand(env.comfyPort, comfyVramMode, { safeMode: launchSafeModeFirst });
      const launchCommandTimeoutMs = launchSafeModeFirst ? 3 * 60_000 : 25_000;
      try {
        await runSshExposedTcpCommand({
          pod: sshPod,
          sshKeyPath: env.sshKeyPath,
          command: launchCommand,
          timeoutMs: launchCommandTimeoutMs
        });
      } catch (tcpErr) {
        const keyPath = path.resolve(expandHomePath(String(env.sshKeyPath || '').trim() || '~/.ssh/id_ed25519'));
        await runSshViaRunpodProxyCommand({
          pod: sshPod,
          keyPath,
          command: launchCommand,
          timeoutMs: launchCommandTimeoutMs
        });
      }
      launchError = '';
      break;
    } catch (err) {
      launchError = String(err?.message || 'Failed to launch ComfyUI remotely.').trim() || 'Failed to launch ComfyUI remotely.';
      comfyChecksState = withComfyCheck(comfyChecksState, 'launch_handoff', 'failed', launchError.slice(0, 300));
      setComfyProgress({
        podStatus: 'launching comfyui',
        statusDetail: `Launch attempt ${launchAttempts} failed: ${launchError.slice(0, 220)}`,
        patch: { comfyChecks: comfyChecksState }
      });
      await new Promise((resolve) => setTimeout(resolve, 1500));
    }
  }
  if (launchError) {
    throw new Error(`${launchError} Ensure your SSH public key is added in RunPod account settings and the private key path is correct.`);
  }
  setComfyProgress({
    podStatus: 'waiting for comfyui',
    statusDetail: launchSafeModeFirst
      ? `Safe-mode ComfyUI launched. Waiting for port ${env.comfyPort} while PyTorch/CUDA finishes startup...`
      : `ComfyUI launched. Re-checking health at ${comfyUrl || proxyUrl}...`,
    patch: { proxyUrl, lastError: '', safeModeRequired: launchSafeModeFirst ? true : state.safeModeRequired, lastLaunchMode: launchSafeModeFirst ? 'safe' : 'normal' }
  });
  const finalHealth = await waitForComfyReady({ timeoutMs: launchSafeModeFirst ? 8 * 60_000 : 2 * 60_000 });
  if (finalHealth.ready) {
    if (finalHealth.readyUrl) comfyUrl = finalHealth.readyUrl;
    const finalSnapshot = (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null;
    const ssh = buildRunpodSshMeta({ pod: finalSnapshot, sshKeyPath: env.sshKeyPath });
    const runtimePorts = getRunpodPodRuntimePorts(finalSnapshot);
    state = saveRunpodComfyState({
      podId,
      proxyUrl,
      podStatus: 'ready',
      statusDetail: 'ComfyUI is reachable. Loading embedded UI...',
      lastError: '',
      safeModeRequired: launchSafeModeFirst ? true : state.safeModeRequired,
      lastLaunchMode: launchSafeModeFirst ? 'safe' : 'normal'
    });
    return {
      podId,
      proxyUrl,
      status: state.podStatus,
      statusDetail: String(state.statusDetail || '').trim(),
      podName: String(finalSnapshot?.name || '').trim(),
      runpodStatus: String(finalSnapshot?.desiredStatus || '').trim(),
      runtimePorts,
      ssh,
      comfyPort: Number(env.comfyPort || 8188) || 8188,
      comfyUrl,
      tunnelWarning,
      portStates: bootstrapPortStates,
      migrationReport: state.migrationReport || null,
      remoteTerminalIo: Array.isArray(state.remoteTerminalIo) ? state.remoteTerminalIo : [],
      comfyChecks: normalizeComfyChecks(state.comfyChecks)
    };
  }
  const localDiag = await collectComfyLocalDiagnostics({
    apiKey: env.apiKey,
    pod: (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null,
    podId,
    sshKeyPath: env.sshKeyPath,
    comfyPort: env.comfyPort,
    tailLines: 80
  });
  if (localDiag?.success) {
    const diagLine = `Local pod check (${localDiag.mode}): http=${Number(localDiag.localHttpCode || 0) || 0}, listener=${localDiag.listenerReady ? 'yes' : 'no'}, main=${localDiag.mainPidReady ? 'yes' : 'no'}`;
    setComfyProgress({
      podStatus: 'waiting for comfyui',
      statusDetail: `${diagLine}.`,
      patch: { lastError: '' }
    });
    if (localDiag.filesystemBlocked) {
      tunnelWarning = `${String(tunnelWarning || '').trim()}${tunnelWarning ? ' ' : ''}ComfyUI process is stuck in kernel filesystem wait (${localDiag.mainState || 'unknown'}/${localDiag.mainWchan || 'unknown'}). This usually means the RunPod /workspace network volume is stalled; restarting the pod may not be enough if the volume stays unhealthy.`.trim();
    }
    if (localDiag.localHttpReady) {
      try {
        const tunnel = await ensureComfyTunnel({
          pod: localDiag.pod || ((await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null),
          sshKeyPath: env.sshKeyPath,
          comfyPort: env.comfyPort
        });
        if (tunnel?.localUrl) {
          comfyUrl = String(tunnel.localUrl || '').trim() || comfyUrl;
          tunnelWarning = `RunPod proxy returned 502; using local SSH tunnel (${comfyUrl}).`;
          const finalSnapshot = (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null;
          const ssh = buildRunpodSshMeta({ pod: finalSnapshot, sshKeyPath: env.sshKeyPath });
          const runtimePorts = getRunpodPodRuntimePorts(finalSnapshot);
          state = saveRunpodComfyState({
            podId,
            proxyUrl,
            podStatus: 'ready',
            statusDetail: 'ComfyUI is reachable via local SSH tunnel. Loading embedded UI...',
            lastError: ''
          });
          return {
            podId,
            proxyUrl,
            status: state.podStatus,
            statusDetail: String(state.statusDetail || '').trim(),
            podName: String(finalSnapshot?.name || '').trim(),
            runpodStatus: String(finalSnapshot?.desiredStatus || '').trim(),
            runtimePorts,
            ssh,
            comfyPort: Number(env.comfyPort || 8188) || 8188,
            comfyUrl,
            tunnelWarning,
            portStates: bootstrapPortStates,
            migrationReport: state.migrationReport || null,
            remoteTerminalIo: Array.isArray(state.remoteTerminalIo) ? state.remoteTerminalIo : [],
            comfyChecks: normalizeComfyChecks(state.comfyChecks)
          };
        }
      } catch (tunnelErr) {
        tunnelWarning =
          String(tunnelWarning || '').trim() ||
          `Local Comfy is healthy but tunnel fallback failed: ${String(tunnelErr?.message || 'unknown error').trim()}`;
      }
    }
    if ((localDiag.listenerReady || localDiag.mainPidReady) && !localDiag.localHttpReady) {
      setComfyProgress({
        podStatus: 'waiting for comfyui',
        statusDetail: `${diagLine}. Normal ComfyUI startup did not open port ${env.comfyPort}; staging local safe-mode runtime and relaunching with custom nodes disabled...`,
        patch: { lastError: '' }
      });
      try {
        const latest = (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot;
        const sshPod = (await hydratePodForSsh(env.apiKey, latest)) || latest;
        const safeCommand = buildComfyLaunchCommand(env.comfyPort, comfyVramMode, { safeMode: true });
        const safeLaunchTimeoutMs = 3 * 60_000;
        try {
          await runSshExposedTcpCommand({
            pod: sshPod,
            sshKeyPath: env.sshKeyPath,
            command: safeCommand,
            timeoutMs: safeLaunchTimeoutMs
          });
        } catch (_tcpErr) {
          const keyPath = path.resolve(expandHomePath(String(env.sshKeyPath || '').trim() || '~/.ssh/id_ed25519'));
          await runSshViaRunpodProxyCommand({
            pod: sshPod,
            keyPath,
            command: safeCommand,
            timeoutMs: safeLaunchTimeoutMs
          });
        }
        setComfyProgress({
          podStatus: 'waiting for comfyui',
          statusDetail: 'Safe-mode ComfyUI launch completed. Waiting for port 8188 while PyTorch/CUDA finishes startup...',
          patch: { lastError: '' }
        });
        const safeHealth = await waitForComfyReady({ timeoutMs: 8 * 60_000 });
        if (safeHealth.ready) {
          if (safeHealth.readyUrl) comfyUrl = safeHealth.readyUrl;
          const finalSnapshot = (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null;
          const ssh = buildRunpodSshMeta({ pod: finalSnapshot, sshKeyPath: env.sshKeyPath });
          const runtimePorts = getRunpodPodRuntimePorts(finalSnapshot);
          state = saveRunpodComfyState({
            podId,
            proxyUrl,
            podStatus: 'ready',
            statusDetail: 'ComfyUI is reachable in safe mode. Custom nodes were disabled because normal startup did not open the port.',
            lastError: '',
            safeModeRequired: true,
            lastLaunchMode: 'safe'
          });
          return {
            podId,
            proxyUrl,
            status: state.podStatus,
            statusDetail: String(state.statusDetail || '').trim(),
            podName: String(finalSnapshot?.name || '').trim(),
            runpodStatus: String(finalSnapshot?.desiredStatus || '').trim(),
            runtimePorts,
            ssh,
            comfyPort: Number(env.comfyPort || 8188) || 8188,
            comfyUrl,
            tunnelWarning: 'ComfyUI is running in safe mode with custom nodes disabled. Normal startup is likely blocked by a custom node, manager startup, or the default ComfyUI database.',
            portStates: bootstrapPortStates,
            migrationReport: state.migrationReport || null,
            remoteTerminalIo: Array.isArray(state.remoteTerminalIo) ? state.remoteTerminalIo : [],
            comfyChecks: normalizeComfyChecks(state.comfyChecks)
          };
        }
        const safeDiag = await collectComfyLocalDiagnostics({
          apiKey: env.apiKey,
          pod: (await findPodSnapshotById(env.apiKey, podId)) || runningPodSnapshot || null,
          podId,
          sshKeyPath: env.sshKeyPath,
          comfyPort: env.comfyPort,
          tailLines: 80
        });
        if (safeDiag?.filesystemBlocked) {
          tunnelWarning = `${String(tunnelWarning || '').trim()}${tunnelWarning ? ' ' : ''}Safe-mode ComfyUI also stuck in kernel filesystem wait (${safeDiag.mainState || 'unknown'}/${safeDiag.mainWchan || 'unknown'}), which points to /workspace network-volume I/O rather than custom nodes or the RunPod proxy.`.trim();
        }
      } catch (safeErr) {
        const safeMsg = String(safeErr?.message || 'Safe-mode ComfyUI launch failed.').trim() || 'Safe-mode ComfyUI launch failed.';
        tunnelWarning = `${String(tunnelWarning || '').trim()}${tunnelWarning ? ' ' : ''}Safe-mode fallback failed: ${safeMsg}`.trim();
      }
    }
    if (localDiag.logTail) {
      const preview = sanitizeSshOutput(String(localDiag.logTail || ''), 320);
      if (preview) {
        tunnelWarning = `${String(tunnelWarning || '').trim()}${tunnelWarning ? ' ' : ''}Local Comfy log tail: ${preview}`.trim();
      }
    }
  }
  const errMsg = `ComfyUI not reachable, check port ${env.comfyPort} and pod startup logs. Last HTTP status: ${finalHealth.lastStatus || 'no response'}.${tunnelWarning ? ` Tunnel warning: ${tunnelWarning}` : ''}`;
  saveRunpodComfyState({ podId, proxyUrl, podStatus: 'failed', statusDetail: 'ComfyUI connection failed.', lastError: errMsg });
  throw new Error(errMsg);
};

const buildComfyFailureHint = (message = '') => {
  const msg = String(message || '').trim();
  if (!msg) return 'Unknown failure during Comfy connect flow.';
  if (/(401|403|unauthori|forbidden|invalid api|api key|runpod api)/i.test(msg)) {
    return `${msg} Check RunPod API key permissions in RunPod Settings > API Keys.`;
  }
  if (/permission denied \(publickey\)/i.test(msg)) {
    return `${msg} RunPod rejected the SSH key. Add the matching public key for the configured private key to RunPod Settings > SSH Public Keys, or change the app's SSH private key path in Access Keys.`;
  }
  if (/ssh endpoint not ready|connect to host .* port .* refused|timed out|ssh exited with 255|permission denied \(publickey\)/i.test(msg)) {
    if (isSshEndpointNotReadyError(msg)) {
      return `${msg} RunPod has exposed the mapping but the TCP service is not accepting connections yet. Wait for the pod ports to finish initializing, especially 8888/HTTP and 22/TCP, then retry.`;
    }
    return `${msg} SSH check failed. Verify pod TCP 22 is exposed and the app is using the same private key that matches your RunPod public key.`;
  }
  if (/no reusable pod|no pod could be selected|not found in your account/i.test(msg)) {
    return `${msg} No usable pod could be selected. Start one pod from the list and retry auto-connect.`;
  }
  if (/did not become running in time|capacity|no longer any instances available|gpu/i.test(msg)) {
    return `${msg} Pod scheduling/capacity issue. Use RunPod's built-in pod migration, then retry Auto Connect ComfyUI with the migrated pod.`;
  }
  if (/filesystem wait|folio_wait|request_wait|network-volume|\/workspace network volume/i.test(msg)) {
    return `${msg} The pod can start Python, but ComfyUI is blocked on RunPod volume I/O before opening port 8188. Stop this pod and try a different data center or recreate/migrate with ComfyUI baked into the template/local container disk; keep only models/assets on the network volume.`;
  }
  if (/not reachable|http status: 502|http status: 404|health check/i.test(msg)) {
    return `${msg} Pod is up but ComfyUI endpoint is not ready yet; startup command or port mapping may still be initializing.`;
  }
  return msg;
};

const collectComfyLocalDiagnostics = async ({
  apiKey = '',
  pod = null,
  podId = '',
  sshKeyPath = '',
  comfyPort = 8188,
  tailLines = 60
} = {}) => {
  const resolvedPodId = String(pod?.id || podId || '').trim();
  if (!resolvedPodId) return { success: false, error: 'No pod selected for local Comfy diagnostics.' };
  let snapshot = pod && typeof pod === 'object' ? pod : null;
  if (!snapshot && apiKey) snapshot = await findPodSnapshotById(apiKey, resolvedPodId);
  if (!snapshot) return { success: false, error: `Pod ${resolvedPodId} not found for diagnostics.` };
  const sshPod = (await hydratePodForSsh(apiKey, snapshot)) || snapshot;
  const port = Math.max(1, Number(comfyPort || 8188) || 8188);
  const lines = Math.max(20, Math.min(200, Number(tailLines || 60) || 60));
  const command = [
    'PORT_PID=""',
    `if command -v lsof >/dev/null 2>&1; then PORT_PID="$(lsof -ti tcp:${port} 2>/dev/null | head -n1 || true)"; fi`,
    `if [ -z "$PORT_PID" ] && command -v ss >/dev/null 2>&1; then PORT_PID="$(ss -ltnp 2>/dev/null | awk '/:${port} / {print $NF}' | head -n1 || true)"; fi`,
    'MAIN_PID="$(pgrep -f \'python .*main.py\' | head -n1 || true)"',
    'MAIN_STATE="none"',
    'MAIN_WCHAN="none"',
    'MAIN_CMD="none"',
    'if [ -n "$MAIN_PID" ]; then MAIN_STATE="$(ps -p "$MAIN_PID" -o stat= 2>/dev/null | xargs || true)"; fi',
    'if [ -n "$MAIN_PID" ] && [ -r "/proc/$MAIN_PID/wchan" ]; then MAIN_WCHAN="$(cat "/proc/$MAIN_PID/wchan" 2>/dev/null || true)"; fi',
    'if [ -n "$MAIN_PID" ] && [ -r "/proc/$MAIN_PID/cmdline" ]; then MAIN_CMD="$(tr "\\0" " " < "/proc/$MAIN_PID/cmdline" 2>/dev/null | sed "s/[[:space:]]\\+/ /g" || true)"; fi',
    `HTTP_CODE="$(python3 - <<'PY'\nimport urllib.request\ntry:\n    r = urllib.request.urlopen('http://127.0.0.1:${port}', timeout=2)\n    print(getattr(r, 'status', 200))\nexcept Exception:\n    print('000')\nPY\n)"`,
    'echo "__diag__ port_pid=${PORT_PID:-none} main_pid=${MAIN_PID:-none} state=${MAIN_STATE:-none} wchan=${MAIN_WCHAN:-none} http=${HTTP_CODE:-000} cmd=${MAIN_CMD:-none}"',
    'if [ -f /tmp/comfyui.log ]; then',
    `  echo "__log_tail__ $(tail -n ${lines} /tmp/comfyui.log | tr '\\n' '|' | sed 's/|$//')"`,
    'elif [ -f /workspace/ComfyUI/comfyui.log ]; then',
    `  echo "__log_tail__ $(tail -n ${lines} /workspace/ComfyUI/comfyui.log | tr '\\n' '|' | sed 's/|$//')"`,
    'else',
    '  echo "__log_tail__ none"',
    'fi'
  ].join('\n');

  const runSshProbe = async () => {
    try {
      const tcpRes = await runSshExposedTcpCommand({
        pod: sshPod,
        sshKeyPath,
        command,
        timeoutMs: 30_000
      });
      return { mode: 'tcp', stdout: String(tcpRes?.stdout || ''), stderr: String(tcpRes?.stderr || '') };
    } catch (tcpErr) {
      const keyPath = path.resolve(expandHomePath(String(sshKeyPath || '').trim() || '~/.ssh/id_ed25519'));
      const proxyRes = await runSshViaRunpodProxyCommand({
        pod: sshPod,
        keyPath,
        command,
        timeoutMs: 35_000
      });
      return { mode: 'proxy', stdout: String(proxyRes?.stdout || ''), stderr: String(proxyRes?.stderr || ''), tcpError: tcpErr };
    }
  };

  try {
    const probe = await runSshProbe();
    const linesOut = String(probe?.stdout || '')
      .split(/\r?\n/)
      .map((line) => String(line || '').trim());
    const diagLine = linesOut.find((line) => line.startsWith('__diag__')) || '';
    const logLine = linesOut.find((line) => line.startsWith('__log_tail__')) || '';
    const portPid = (diagLine.match(/port_pid=([^\s]+)/i)?.[1] || 'none').trim();
    const mainPid = (diagLine.match(/main_pid=([^\s]+)/i)?.[1] || 'none').trim();
    const mainState = (diagLine.match(/state=([^\s]+)/i)?.[1] || 'none').trim();
    const mainWchan = (diagLine.match(/wchan=([^\s]+)/i)?.[1] || 'none').trim();
    const httpCode = Number(diagLine.match(/http=([0-9]+)/i)?.[1] || 0) || 0;
    const mainCommand = sanitizeSshOutput((diagLine.match(/\scmd=(.+)$/i)?.[1] || 'none').trim(), 1000);
    const logTailRaw = logLine ? logLine.replace('__log_tail__', '').trim() : 'none';
    const logTail = sanitizeSshOutput(logTailRaw.replace(/\|/g, '\n'), 2500);
    return {
      success: true,
      pod: sshPod,
      mode: String(probe?.mode || 'tcp').trim(),
      listenerReady: !!portPid && portPid !== 'none',
      mainPidReady: !!mainPid && mainPid !== 'none',
      mainState,
      mainWchan,
      mainCommand,
      safeModeProcess: /disable-all-custom-nodes|comfyui-runtime-user|\/tmp\/ComfyUI-runtime/i.test(mainCommand),
      filesystemBlocked: /^D/i.test(mainState) || /folio_wait|request_wait|nfs|fuse|io_schedule/i.test(mainWchan),
      localHttpCode: httpCode,
      localHttpReady: httpCode === 200,
      logTail,
      stderr: sanitizeSshOutput(String(probe?.stderr || ''), 1200)
    };
  } catch (err) {
    return {
      success: false,
      pod: sshPod,
      error: String(err?.message || 'Could not collect local Comfy diagnostics.').trim() || 'Could not collect local Comfy diagnostics.'
    };
  }
};

const isRecoverableComfySshPreflightError = (message = '') => {
  const msg = String(message || '').trim();
  if (!msg) return false;
  return /(ssh authentication failed|ssh preflight|ssh-over-tcp|pod ssh-over-tcp endpoint is unavailable|connection refused|permission denied \(publickey\)|ssh exited with 255|timed out while checking pod access)/i.test(
    msg
  );
};

const waitForRunpodComfyBootstrap = async ({
  apiKey = '',
  podId = '',
  comfyPort = 8188,
  timeoutMs = 90_000,
  onProgress = null
} = {}) => {
  const emit = typeof onProgress === 'function' ? onProgress : () => {};
  const startedAt = Date.now();
  const probePort = async (probePodId = '', port = 0) => {
    const p = Math.max(1, Number(port || 0) || 0);
    const url = buildComfyProxyUrl(probePodId, p);
    if (!probePodId || !p || !url) return { port: p, state: 'unknown', status: 0, url: '' };
    const probe = await runpodProbeUrl(url, { timeoutMs: 1500 });
    const status = Number(probe?.status || 0) || 0;
    let state = 'unknown';
    if (status === 200) state = 'ready';
    else if (status === 502 || status === 404 || status === 524 || status === 0) state = 'initializing';
    else if (status === 403) state = 'forbidden';
    else if (status > 0) state = 'error';
    return { port: p, state, status, url };
  };

  let lastSnapshot = null;
  let lastPortStates = [];
  while (Date.now() - startedAt < Math.max(2_500, Number(timeoutMs || 90_000))) {
    assertRunpodComfyConnectNotAborted();
    const snapshot = (await findPodSnapshotById(apiKey, podId)) || null;
    lastSnapshot = snapshot;
    const effectivePodId = String(snapshot?.id || podId || '').trim();
    const sshEndpoint = getRunpodExposedSshEndpoint(snapshot);
    const portStates = await Promise.all([probePort(effectivePodId, comfyPort), probePort(effectivePodId, 8888)]);
    lastPortStates = portStates;
    const comfyState = portStates.find((entry) => Number(entry?.port || 0) === Number(comfyPort || 8188)) || null;
    const jupyterState = portStates.find((entry) => Number(entry?.port || 0) === 8888) || null;
    const elapsedSec = Math.max(0, Math.round((Date.now() - startedAt) / 1000));
    emit({
      snapshot,
      portStates,
      sshEndpoint,
      elapsedSec,
      detail:
        `Port snapshot: 8188 ${String(comfyState?.state || 'unknown')} ${comfyState?.status ? `(HTTP ${comfyState.status})` : ''} • ` +
        `8888 ${String(jupyterState?.state || 'unknown')} ${jupyterState?.status ? `(HTTP ${jupyterState.status})` : ''} • ` +
        `22/tcp ${sshEndpoint?.host && sshEndpoint?.port ? `exposed at ${sshEndpoint.host}:${sshEndpoint.port}` : 'not exposed yet'}`
    });
    if (
      (Number(comfyState?.status || 0) === 200) ||
      (Number(jupyterState?.status || 0) === 200)
    ) {
      return { snapshot, portStates, sshEndpoint, ready: true };
    }
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
  return { snapshot: lastSnapshot, portStates: lastPortStates, sshEndpoint: getRunpodExposedSshEndpoint(lastSnapshot), ready: false };
};

const tryAutoRecoverComfyFailure = async (payload = {}, originalError = '') => {
  const env = getRunpodComfyEnv(payload);
  if (!env.apiKey) return null;

  const candidates = [];
  const state = loadRunpodComfyState();
  const persistedPodId = String(state.podId || '').trim();
  if (persistedPodId) candidates.push(persistedPodId);

  try {
    const newest = await getMostRecentPodSnapshot(env.apiKey);
    const newestId = String(newest?.id || '').trim();
    if (newestId && !candidates.includes(newestId)) candidates.push(newestId);
  } catch (_err) {}

  for (const candidatePodId of candidates) {
    const pod = await findPodSnapshotById(env.apiKey, candidatePodId);
    if (!pod || !isRunpodPodRunning(pod)) continue;
    const proxyUrl = buildComfyProxyUrl(candidatePodId, env.comfyPort);
    if (!proxyUrl) continue;
    const probe = await runpodProbeUrl(proxyUrl, { timeoutMs: 7000 });
    const status = Number(probe?.status || 0) || 0;
    if (probe.success && status === 200) {
      const recovered = saveRunpodComfyState({
        podId: candidatePodId,
        proxyUrl,
        podStatus: 'ready',
        statusDetail: `Recovered automatically: pod ${candidatePodId} is already serving ComfyUI.`,
        lastError: ''
      });
      const ssh = buildRunpodSshMeta({ pod, sshKeyPath: env.sshKeyPath });
      const runtimePorts = getRunpodPodRuntimePorts(pod);
      return {
        success: true,
        recovered: true,
        podId: candidatePodId,
        proxyUrl,
        status: recovered.podStatus,
        statusDetail: String(recovered.statusDetail || '').trim(),
        podName: String(pod?.name || '').trim(),
        runpodStatus: String(pod?.desiredStatus || '').trim(),
        runtimePorts,
        ssh,
        comfyPort: Number(env.comfyPort || 8188) || 8188,
        comfyUrl: proxyUrl,
        error: '',
        migrationReport: recovered.migrationReport || null,
        remoteTerminalIo: Array.isArray(recovered.remoteTerminalIo) ? recovered.remoteTerminalIo : [],
        sshAuth: normalizeComfySshAuth(recovered.sshAuth),
        comfyChecks: normalizeComfyChecks(recovered.comfyChecks)
      };
    }
  }

  const detailed = buildComfyFailureHint(originalError);
  const failed = saveRunpodComfyState({
    podStatus: 'failed',
    statusDetail: 'Comfy connect failed.',
    lastError: detailed
  });
  return {
    success: false,
    recovered: false,
    error: detailed,
    podId: failed.podId,
    proxyUrl: failed.proxyUrl,
    status: failed.podStatus,
    statusDetail: failed.statusDetail,
    migrationReport: failed.migrationReport || null,
    remoteTerminalIo: Array.isArray(failed.remoteTerminalIo) ? failed.remoteTerminalIo : [],
    sshAuth: normalizeComfySshAuth(failed.sshAuth),
    comfyChecks: normalizeComfyChecks(failed.comfyChecks)
  };
};

ipcMain.handle('runpod-comfy-connect', async (_event, payload = {}) => {
  if (runpodComfyConnectInFlight) {
    const state = loadRunpodComfyState();
    return {
      success: false,
      inProgress: true,
      error: 'Comfy connect is already in progress. Please wait for it to finish.',
      podId: state.podId,
      proxyUrl: state.proxyUrl,
      status: state.podStatus,
      statusDetail: state.statusDetail,
      migrationReport: state.migrationReport || null,
      remoteTerminalIo: Array.isArray(state.remoteTerminalIo) ? state.remoteTerminalIo : [],
      sshAuth: normalizeComfySshAuth(state.sshAuth),
      comfyChecks: normalizeComfyChecks(state.comfyChecks)
    };
  }
  runpodComfyConnectAbortRequested = false;
  runpodComfyConnectInFlight = true;
  try {
    const result = await connectRunpodComfy(payload);
    return { success: true, ...result };
  } catch (err) {
    const message = String(err?.message || 'Failed to connect to RunPod ComfyUI.').trim() || 'Failed to connect to RunPod ComfyUI.';
    if (isRunpodComfyConnectAbortedError(message)) {
      const state = saveRunpodComfyState({
        podStatus: 'idle',
        statusDetail: 'Comfy connect cancelled.',
        lastError: '',
        comfyChecks: createDefaultComfyChecks()
      });
      return {
        success: false,
        cancelled: true,
        error: '',
        podId: state.podId,
        proxyUrl: state.proxyUrl,
        status: state.podStatus,
        statusDetail: state.statusDetail,
        migrationReport: state.migrationReport || null,
        remoteTerminalIo: Array.isArray(state.remoteTerminalIo) ? state.remoteTerminalIo : [],
        sshAuth: normalizeComfySshAuth(state.sshAuth),
        comfyChecks: normalizeComfyChecks(state.comfyChecks)
      };
    }
    const recovered = await tryAutoRecoverComfyFailure(payload, message);
    if (recovered && recovered.success) {
      return recovered;
    }
    if (recovered) return recovered;
    const state = saveRunpodComfyState({ podStatus: 'failed', statusDetail: 'Comfy connect failed.', lastError: buildComfyFailureHint(message) });
    return {
      success: false,
      error: String(state.lastError || message).trim(),
      podId: state.podId,
      proxyUrl: state.proxyUrl,
      status: state.podStatus,
      statusDetail: state.statusDetail,
      migrationReport: state.migrationReport || null,
      remoteTerminalIo: Array.isArray(state.remoteTerminalIo) ? state.remoteTerminalIo : [],
      sshAuth: normalizeComfySshAuth(state.sshAuth),
      comfyChecks: normalizeComfyChecks(state.comfyChecks)
    };
  } finally {
    runpodComfyConnectInFlight = false;
    runpodComfyConnectAbortRequested = false;
  }
});

ipcMain.handle('runpod-comfy-migrate-gpu', async (_event, payload = {}) => {
  const apiKey = sanitizeRunpodApiKey(payload?.apiKey || '');
  const sourcePodId = String(payload?.sourcePodId || '').trim();
  const gpuTypeId = String(payload?.gpuTypeId || '').trim();
  const env = getRunpodComfyEnv(payload);
  const comfyPort = Number(env.comfyPort || 8188) || 8188;
  if (!apiKey) return { success: false, error: 'RUNPOD_API_KEY is missing.' };
  if (!sourcePodId) return { success: false, error: 'Source pod ID is required.' };
  if (!gpuTypeId) return { success: false, error: 'Select a GPU type first.' };
  try {
    try {
      await stopComfyTunnel();
    } catch (_err) {}
    try {
      await runpodGraphqlRequest(apiKey, RUNPOD_STOP_POD_MUTATION, { podId: sourcePodId });
    } catch (stopErr) {
      const msg = String(stopErr?.message || '').trim();
      if (msg && !/already|stopped|not running|cannot stop/i.test(msg)) {
        throw new Error(`Could not stop source pod before GPU migration: ${msg}`);
      }
    }
    const migrated = await createMigratedPodFromSource({
      apiKey,
      sourcePodId,
      comfyPort,
      preferredGpuTypeId: gpuTypeId
    });
    const pod = normalizeRunpodPod(migrated?.pod || null);
    if (!pod) throw new Error('RunPod did not return a migrated pod.');
    const nextPodId = String(pod.id || '').trim();
    const next = saveRunpodComfyState({
      podId: nextPodId,
      proxyUrl: buildComfyProxyUrl(nextPodId, comfyPort),
      templateId: String(migrated?.config?.templateId || pod.templateId || '').trim(),
      networkVolumeId: String(migrated?.config?.networkVolumeId || pod.networkVolumeId || '').trim(),
      gpuTypeId: String(migrated?.config?.gpuTypeId || pod.gpuTypeId || gpuTypeId).trim(),
      dataCenterId: String(migrated?.config?.dataCenterId || pod.dataCenterId || '').trim(),
      podStatus: 'starting',
      statusDetail: `GPU migration started: ${sourcePodId} -> ${nextPodId} (${gpuTypeId}).`,
      lastStartedTime: Date.now(),
      lastError: '',
      migrationReport: migrated?.parity || null,
      comfyChecks: createDefaultComfyChecks()
    });
    return {
      success: true,
      pod,
      migrated: true,
      migratedFromPodId: sourcePodId,
      migratedToPodId: nextPodId,
      selectedGpuTypeId: gpuTypeId,
      proxyUrl: next.proxyUrl,
      status: next.podStatus,
      statusDetail: next.statusDetail,
      cloudType: String(migrated?.config?.cloudType || '').trim(),
      dataCenterId: String(migrated?.config?.dataCenterId || '').trim(),
      migrationReport: migrated?.parity || null,
      comfyChecks: normalizeComfyChecks(next.comfyChecks)
    };
  } catch (err) {
    const message = String(err?.message || 'GPU migration failed.').trim() || 'GPU migration failed.';
    const next = saveRunpodComfyState({
      podStatus: 'failed',
      statusDetail: 'GPU migration failed.',
      lastError: message
    });
    return {
      success: false,
      error: message,
      podId: next.podId,
      proxyUrl: next.proxyUrl,
      status: next.podStatus,
      statusDetail: next.statusDetail,
      migrationReport: next.migrationReport || null,
      comfyChecks: normalizeComfyChecks(next.comfyChecks)
    };
  }
});

ipcMain.handle('runpod-comfy-stop', async (_event, payload = {}) => {
  const env = getRunpodComfyEnv(payload);
  const state = loadRunpodComfyState();
  const podId = String(state.podId || env.podId || '').trim();
  if (!env.apiKey) return { success: false, error: 'RUNPOD_API_KEY is missing.' };
  if (!podId) return { success: false, error: 'No pod ID available to stop.' };
  try {
    runpodComfyConnectAbortRequested = true;
    await stopComfyTunnel();
    const stopResult = await runpodGraphqlRequest(env.apiKey, RUNPOD_STOP_POD_MUTATION, { podId });
    const stoppedPod = normalizeRunpodPod(stopResult?.podStop || null);
    const next = saveRunpodComfyState({
      podStatus: 'idle',
      statusDetail: 'Pod stopped.',
      lastError: '',
      comfyChecks: createDefaultComfyChecks()
    });
    return {
      success: true,
      podId: next.podId,
      podName: String(stoppedPod?.name || '').trim(),
      runpodStatus: String(stoppedPod?.desiredStatus || 'STOPPED').trim(),
      proxyUrl: next.proxyUrl,
      status: next.podStatus,
      statusDetail: next.statusDetail,
      remoteTerminalIo: Array.isArray(next.remoteTerminalIo) ? next.remoteTerminalIo : [],
      comfyChecks: normalizeComfyChecks(next.comfyChecks)
    };
  } catch (err) {
    const message = String(err?.message || 'Could not stop pod.').trim() || 'Could not stop pod.';
    const next = saveRunpodComfyState({ podStatus: 'failed', statusDetail: 'Stop request failed.', lastError: message });
    return {
      success: false,
      error: message,
      podId: next.podId,
      proxyUrl: next.proxyUrl,
      status: next.podStatus,
      statusDetail: next.statusDetail,
      remoteTerminalIo: Array.isArray(next.remoteTerminalIo) ? next.remoteTerminalIo : [],
      comfyChecks: normalizeComfyChecks(next.comfyChecks)
    };
  }
});

ipcMain.handle('runpod-comfy-health', async (_event, payload = {}) => {
  const env = getRunpodComfyEnv(payload);
  const state = loadRunpodComfyState();
  const podId = String(state.podId || env.podId || '').trim();
  const proxyUrl = buildComfyProxyUrl(podId, env.comfyPort);
  if (!podId || !proxyUrl) return { success: true, ready: false, status: 0, podId: '', proxyUrl: '', comfyUrl: '' };
  const comfyUrl = proxyUrl;
  const probe = await runpodProbeUrl(comfyUrl, { timeoutMs: 10_000 });
  const fallbackProbe = !probe.success || Number(probe.status || 0) !== 200 ? await runpodProbeUrl(proxyUrl, { timeoutMs: 10_000 }) : null;
  const readyPrimary = probe.success && Number(probe.status || 0) === 200;
  const readyFallback = !!(fallbackProbe?.success && Number(fallbackProbe?.status || 0) === 200);
  return {
    success: !!(probe.success || fallbackProbe?.success),
    ready: readyPrimary || readyFallback,
    status: readyPrimary ? Number(probe.status || 0) || 0 : Number(fallbackProbe?.status || probe.status || 0) || 0,
    error: readyPrimary || readyFallback ? '' : String(probe.error || fallbackProbe?.error || '').trim(),
    podId,
    proxyUrl,
    comfyUrl: readyPrimary ? comfyUrl : readyFallback ? proxyUrl : comfyUrl
  };
});

ipcMain.handle('runpod-comfy-runtime-logs', async (_event, payload = {}) => {
  const env = getRunpodComfyEnv(payload);
  const state = loadRunpodComfyState();
  const podId = String(payload?.podId || state.podId || env.podId || '').trim();
  if (!env.apiKey) return { success: false, error: 'RUNPOD_API_KEY is missing.', text: '' };
  if (!podId) return { success: false, error: 'No pod selected.', text: '' };
  const lines = Math.max(40, Math.min(2000, Number(payload?.lines || 260) || 260));
  const pod = await findPodSnapshotById(env.apiKey, podId);
  if (!pod) return { success: false, error: `Pod ${podId} was not found.`, text: '' };
  const sshPod = (await hydratePodForSsh(env.apiKey, pod)) || pod;
  const command = [
    `echo "__ts__ $(date -u +%Y-%m-%dT%H:%M:%SZ)"`,
    `echo "__pod__ ${podId}"`,
    `if [ -f /tmp/comfyui.log ]; then`,
    `  echo "=== /tmp/comfyui.log ==="`,
    `  tail -n ${lines} /tmp/comfyui.log`,
    `elif [ -f /workspace/ComfyUI/comfyui.log ]; then`,
    `  echo "=== /workspace/ComfyUI/comfyui.log ==="`,
    `  tail -n ${lines} /workspace/ComfyUI/comfyui.log`,
    `else`,
    `  echo "__missing__ /workspace/ComfyUI/comfyui.log not found"`,
    `fi`
  ].join('\n');
  try {
    const tcpRes = await runSshExposedTcpCommand({
      pod: sshPod,
      sshKeyPath: env.sshKeyPath,
      command,
      timeoutMs: 30_000
    });
    return {
      success: true,
      mode: 'tcp',
      podId,
      text: String(tcpRes?.stdout || '').trim(),
      stderr: sanitizeSshOutput(String(tcpRes?.stderr || ''), 1200)
    };
  } catch (tcpErr) {
    try {
      const keyPath = path.resolve(expandHomePath(String(env.sshKeyPath || '').trim() || '~/.ssh/id_ed25519'));
      const proxyRes = await runSshViaRunpodProxyCommand({
        pod: sshPod,
        keyPath,
        command,
        timeoutMs: 35_000
      });
      return {
        success: true,
        mode: 'proxy',
        podId,
        text: String(proxyRes?.stdout || '').trim(),
        stderr: sanitizeSshOutput(String(proxyRes?.stderr || ''), 1200)
      };
    } catch (_proxyErr) {
      return {
        success: false,
        podId,
        text: '',
        error: String(tcpErr?.message || 'Could not read Comfy runtime logs via SSH.').trim() || 'Could not read Comfy runtime logs via SSH.'
      };
    }
  }
});

ipcMain.handle('runpod-comfy-status', async (_event, payload = {}) => {
  const env = getRunpodComfyEnv(payload);
  const state = loadRunpodComfyState();
  const connectInFlight = !!runpodComfyConnectInFlight && !runpodComfyConnectAbortRequested;
  const podId = String(state.podId || env.podId || '').trim();
  let resolvedPodId = podId;
  let proxyUrl = buildComfyProxyUrl(resolvedPodId, env.comfyPort);
  let comfyUrl = proxyUrl;
  let podStatus = String(state.podStatus || 'idle').trim() || 'idle';
  let statusDetail = String(state.statusDetail || '').trim();
  let lastError = String(state.lastError || '').trim();
  let ready = false;
  let healthStatus = 0;
  let portStates = [];
  let pod = null;
  if (env.apiKey) {
    if (resolvedPodId) pod = await findPodSnapshotById(env.apiKey, resolvedPodId);
    if ((!pod || !isRunpodPodRunning(pod)) && env.apiKey) {
      try {
        const newest = await getMostRecentPodSnapshot(env.apiKey);
        if (newest?.id) {
          const newestId = String(newest.id || '').trim();
          const shouldSwitch = newestId && newestId !== resolvedPodId;
          if (shouldSwitch) {
            resolvedPodId = newestId;
            pod = newest;
            proxyUrl = buildComfyProxyUrl(resolvedPodId, env.comfyPort);
            comfyUrl = proxyUrl;
            podStatus = isRunpodPodRunning(pod) ? 'starting' : podStatus;
            statusDetail = `Switched to most recent pod ${resolvedPodId}.`;
          }
        }
      } catch (_err) {}
    }
    if ((!pod || !isRunpodPodRunning(pod)) && env.apiKey) {
      try {
        const restPods = await runpodRestRequest(env.apiKey, '/pods?includeMachine=true&includeNetworkVolume=true');
        const normalized = (Array.isArray(restPods) ? restPods : []).map((entry) => normalizeRunpodPod(entry)).filter(Boolean);
        const running = pickMostRecentRunningRunpodPod(normalized);
        const fallback = running || pickMostRecentRunpodPod(normalized);
        if (fallback?.id) {
          const fallbackId = String(fallback.id || '').trim();
          if (fallbackId && fallbackId !== resolvedPodId) {
            resolvedPodId = fallbackId;
            pod = fallback;
            proxyUrl = buildComfyProxyUrl(resolvedPodId, env.comfyPort);
            comfyUrl = proxyUrl;
            podStatus = isRunpodPodRunning(pod) ? 'starting' : podStatus;
            statusDetail = `Switched to running pod ${resolvedPodId}.`;
          }
        }
      } catch (_err) {}
    }
  }
  if (resolvedPodId && env.apiKey) {
    if (pod) {
      const runpodStatus = String(pod.desiredStatus || '').trim().toLowerCase();
      if (isRunpodPodRunning(pod)) {
        if (!/starting|migrating|launching comfyui|waiting for comfyui|ready/i.test(podStatus)) {
          podStatus = 'starting';
        }
      } else if (/stop|exit|terminated|suspend|offline|idle/.test(runpodStatus)) {
        podStatus = 'idle';
      } else if (runpodStatus) {
        podStatus = runpodStatus;
      }
    }
    if (proxyUrl) {
      const primary = await runpodProbeUrl(comfyUrl, { timeoutMs: 8000 });
      const fallback = !primary.success || Number(primary.status || 0) !== 200 ? await runpodProbeUrl(proxyUrl, { timeoutMs: 8000 }) : null;
      const primaryReady = primary.success && Number(primary.status || 0) === 200;
      const fallbackReady = !!(fallback?.success && Number(fallback?.status || 0) === 200);
      ready = primaryReady || fallbackReady;
      healthStatus = Number((primaryReady ? primary.status : fallback?.status || primary.status) || 0) || 0;
      if (!primaryReady && fallbackReady) comfyUrl = proxyUrl;
      if (ready) podStatus = 'ready';
    }
    const probePort = async (port = 0) => {
      const p = Math.max(1, Number(port || 0) || 0);
      if (!p) return { port: 0, state: 'unknown', status: 0, url: '' };
      const url = buildComfyProxyUrl(resolvedPodId, p);
      if (!url) return { port: p, state: 'unknown', status: 0, url: '' };
      const probe = await runpodProbeUrl(url, { timeoutMs: 6000 });
      const status = Number(probe?.status || 0) || 0;
      let state = 'unknown';
      if (status === 200) state = 'ready';
      else if (status === 502 || status === 404 || status === 524 || status === 0) state = 'initializing';
      else if (status === 403) state = 'forbidden';
      else if (status > 0) state = 'error';
      return { port: p, state, status, url };
    };
    portStates = await Promise.all([probePort(env.comfyPort), probePort(8888)]);
  }
  const startupElapsedMs = Number(state.lastStartedTime || 0) > 0 ? Date.now() - Number(state.lastStartedTime || 0) : 0;
  if (
    !connectInFlight &&
    !ready &&
    pod &&
    isRunpodPodRunning(pod) &&
    /launching comfyui|waiting for comfyui/i.test(podStatus) &&
    startupElapsedMs > 10 * 60_000
  ) {
    const elapsedSec = Math.max(0, Math.round(startupElapsedMs / 1000));
    podStatus = 'failed';
    statusDetail = 'ComfyUI startup watchdog tripped.';
    lastError =
      `ComfyUI did not return HTTP 200 on port ${Number(env.comfyPort || 8188) || 8188} after ${elapsedSec}s. ` +
      `RunPod status is ${String(pod?.desiredStatus || 'unknown').trim() || 'unknown'}; proxy status is ${healthStatus || 'no response'}. ` +
      'Use the runtime diagnostics/log panel, then retry Auto Connect after fixing SSH access or pod startup.';
  }
  if ((!pod || !isRunpodPodRunning(pod)) && !ready) {
    if (String(state.podStatus || '').trim().toLowerCase() === 'failed') {
      podStatus = 'failed';
      statusDetail = String(state.statusDetail || statusDetail || 'Comfy connect failed.').trim();
      lastError = String(state.lastError || lastError || '').trim();
    } else {
      podStatus = 'idle';
      if (!statusDetail || /starting|launching comfyui|waiting for comfyui|connecting/i.test(statusDetail)) {
        statusDetail = resolvedPodId ? `Pod ${resolvedPodId} is not running.` : 'No ComfyUI pod is running.';
      }
      lastError = '';
    }
    await stopComfyTunnel();
  }
  if (podStatus !== 'failed') lastError = '';
  if (connectInFlight && pod && isRunpodPodRunning(pod)) {
    podStatus = String(state.podStatus || podStatus || 'idle').trim() || 'idle';
    statusDetail = String(state.statusDetail || statusDetail || '').trim();
    lastError = String(state.lastError || lastError || '').trim();
  }
  const next = connectInFlight
    ? {
        ...state,
        podId: resolvedPodId || state.podId || '',
        proxyUrl: proxyUrl || state.proxyUrl || '',
        podStatus,
        statusDetail,
        lastError
      }
    : saveRunpodComfyState({
        podId: resolvedPodId,
        proxyUrl,
        podStatus,
        statusDetail,
        lastError
      });
  const ssh = buildRunpodSshMeta({ pod, sshKeyPath: env.sshKeyPath });
  ssh.auth = normalizeComfySshAuth(next.sshAuth);
  const runtimePorts = getRunpodPodRuntimePorts(pod);
  return {
    success: true,
    podId: next.podId,
    podName: String(pod?.name || '').trim(),
    runpodStatus: String(pod?.desiredStatus || '').trim(),
    proxyUrl: next.proxyUrl,
    comfyUrl,
    podStatus: next.podStatus,
    statusDetail: String(next.statusDetail || '').trim(),
    lastError: next.lastError,
    lastStartedTime: Number(next.lastStartedTime || 0) || 0,
    migrationReport: next.migrationReport || null,
    remoteTerminalIo: Array.isArray(next.remoteTerminalIo) ? next.remoteTerminalIo : [],
    ready,
    healthStatus,
    runtimePorts,
    ssh,
    sshAuth: normalizeComfySshAuth(next.sshAuth),
    comfyPort: Number(env.comfyPort || 8188) || 8188,
    tunnelActive: !!activeComfyTunnel?.child,
    tunnelLocalPort: Number(activeComfyTunnel?.localPort || 0) || 0,
    portStates,
    comfyChecks: normalizeComfyChecks(next.comfyChecks)
  };
});

ipcMain.handle('runpod-comfy-prepare-segments', async (_event, payload = {}) => {
  try {
    const audioPath = path.resolve(expandHomePath(String(payload?.audioPath || '').trim()));
    if (!audioPath || !fs.existsSync(audioPath)) {
      return { success: false, error: 'Audio file not found.' };
    }
    const testMode = !!payload?.testMode;
    const fullAudioMode = !!payload?.fullAudioMode;
    const maxSegmentSec = Math.max(1, Math.min(7, Number(payload?.maxSegmentSec || 7) || 7));
    const leadingSilenceSec = Math.max(0, Math.min(4, Number(payload?.leadingSilenceSec ?? 1.5) || 0));
    const trimStartSec = Math.max(0, Number(payload?.trimStartSec || 0) || 0);
    const trimEndSec = Math.max(0, Number(payload?.trimEndSec || 0) || 0);
    const silenceDb = Number.isFinite(Number(payload?.silenceDb)) ? Number(payload.silenceDb) : -34;
    const minSilenceSec = Number.isFinite(Number(payload?.minSilenceSec)) ? Number(payload.minSilenceSec) : 0.22;
    const prepared = await splitAudioForComfy({
      audioPath,
      maxSegmentSec: testMode ? 7 : maxSegmentSec,
      singleSegmentSec: !fullAudioMode && testMode ? maxSegmentSec : 0,
      fullAudioMode,
      leadingSilenceSec,
      trimStartSec,
      trimEndSec,
      noiseDb: silenceDb,
      minSilenceSec
    });
    return { success: true, ...prepared };
  } catch (err) {
    return {
      success: false,
      error: String(err?.message || 'Could not prepare audio segments.').trim() || 'Could not prepare audio segments.'
    };
  }
});

ipcMain.handle('runpod-comfy-generate-segment', async (_event, payload = {}) => {
  try {
    const proxyUrl = sanitizeComfyProxyUrl(payload?.proxyUrl || '');
    if (!proxyUrl) return { success: false, error: 'Comfy proxy URL is missing.' };
    const audioSegmentPath = path.resolve(expandHomePath(String(payload?.audioSegmentPath || '').trim()));
    const imagePath = path.resolve(expandHomePath(String(payload?.imagePath || '').trim()));
    if (!audioSegmentPath || !fs.existsSync(audioSegmentPath)) return { success: false, error: 'Prepared audio segment file is missing.' };
    if (!imagePath || !fs.existsSync(imagePath)) return { success: false, error: 'First frame image file is missing.' };
    const workflowResolution = resolveComfyWorkflowTemplate({
      workflowTemplate: payload?.workflowTemplate || null,
      workflowName: String(payload?.workflowName || '').trim(),
      workflowPath: String(payload?.workflowPath || '').trim()
    });
    const workflowTemplate = workflowResolution.template;
    const promptText = String(payload?.promptText || '').trim();
    const lengthSeconds = normalizeComfyLengthSeconds(payload?.lengthSeconds || 7);
    const stage1SeedControl = String(payload?.stage1SeedControl || 'random').trim().toLowerCase() === 'fixed' ? 'fixed' : 'random';
    const stage1Seed = String(payload?.stage1Seed ?? '').trim();
    const segmentIndex = Math.max(1, Number(payload?.segmentIndex || 1) || 1);
    const segmentTotal = Math.max(segmentIndex, Number(payload?.segmentTotal || segmentIndex) || segmentIndex);
    const historyTimeoutMs = Math.max(120_000, Number(payload?.historyTimeoutMs || 15 * 60_000) || 15 * 60_000);
    const preferredOutputNodeId = String(payload?.preferredOutputNodeId || '').trim();
    const result = await runComfyWorkflowSegment({
      proxyUrl,
      workflowTemplate,
      audioSegmentPath,
      imagePath,
      promptText,
      lengthSeconds,
      stage1SeedControl,
      stage1Seed,
      preferredOutputNodeId,
      segmentIndex,
      segmentTotal,
      historyTimeoutMs,
      onProgress: (progress) => emitRunpodComfyProgress(_event?.sender, progress)
    });
    return {
      success: true,
      workflowSource: String(workflowResolution?.source || '').trim() || 'unknown',
      workflowName: String(workflowResolution?.name || '').trim() || '',
      ...result
    };
  } catch (err) {
    const message = String(err?.message || 'Comfy generation failed.').trim() || 'Comfy generation failed.';
    emitRunpodComfyProgress(_event?.sender, {
      segmentIndex: Math.max(1, Number(payload?.segmentIndex || 1) || 1),
      segmentTotal: Math.max(1, Number(payload?.segmentTotal || payload?.segmentIndex || 1) || 1),
      phase: 'error',
      status: 'error',
      detail: message,
      meta: { error: message }
    });
    return {
      success: false,
      error: message
    };
  }
});

ipcMain.handle('runpod-comfy-interrupt', async (_event, payload = {}) => {
  try {
    const proxyUrl = sanitizeComfyProxyUrl(payload?.proxyUrl || '');
    if (!proxyUrl) return { success: false, error: 'Comfy proxy URL is missing.' };
    const res = await comfyApiRequest({
      proxyUrl,
      endpoint: '/interrupt',
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: '{}',
      timeoutMs: 15_000
    });
    if (!res.ok) {
      return {
        success: false,
        status: Number(res?.status || 0) || 0,
        error: String(res?.json?.error || res?.json?.message || res?.text || 'Interrupt request failed.').trim() || 'Interrupt request failed.'
      };
    }
    return { success: true, status: Number(res?.status || 200) || 200 };
  } catch (err) {
    return {
      success: false,
      error: String(err?.message || 'Interrupt request failed.').trim() || 'Interrupt request failed.'
    };
  }
});

ipcMain.handle('runpod-comfy-set-workflow-template', async (_event, payload = {}) => {
  try {
    const workflowTemplate = payload?.workflowTemplate || null;
    const workflowName = String(payload?.workflowName || '').trim();
    const saved = persistComfyWorkflowTemplate({ workflowTemplate, workflowName });
    return {
      success: true,
      workflowName: String(saved?.name || '').trim(),
      workflowPath: String(saved?.path || '').trim(),
      workflowSource: 'persisted'
    };
  } catch (err) {
    return {
      success: false,
      error: String(err?.message || 'Could not save Comfy API workflow template.').trim() || 'Could not save Comfy API workflow template.'
    };
  }
});

ipcMain.handle('runpod-comfy-workflow-status', async (_event, payload = {}) => {
  try {
    const envPath = String(payload?.workflowPath || process.env.COMFY_WORKFLOW_API_PATH || '').trim();
    if (envPath) {
      const loaded = loadComfyWorkflowTemplateFromFile(envPath);
      return {
        success: true,
        configured: true,
        workflowName: String(loaded?.name || '').trim(),
        workflowPath: String(loaded?.path || '').trim(),
        workflowSource: 'env'
      };
    }
    const persisted = loadPersistedComfyWorkflowTemplate();
    if (persisted?.template) {
      return {
        success: true,
        configured: true,
        workflowName: String(persisted?.name || '').trim(),
        workflowPath: String(persisted?.path || '').trim(),
        workflowSource: 'persisted'
      };
    }
    const discovered = discoverComfyWorkflowTemplateFromDownloads();
    if (discovered?.template) {
      const persistedFromDiscovery = persistComfyWorkflowTemplate({
        workflowTemplate: discovered.template,
        workflowName: discovered.name
      });
      return {
        success: true,
        configured: true,
        workflowName: String(persistedFromDiscovery?.name || '').trim(),
        workflowPath: String(persistedFromDiscovery?.path || '').trim(),
        workflowSource: 'downloads-auto'
      };
    }
    return {
      success: true,
      configured: false,
      workflowName: '',
      workflowPath: '',
      workflowSource: ''
    };
  } catch (err) {
    return {
      success: false,
      configured: false,
      workflowName: '',
      workflowPath: '',
      workflowSource: '',
      error: String(err?.message || 'Could not read workflow profile status.').trim() || 'Could not read workflow profile status.'
    };
  }
});

ipcMain.handle('runpod-comfy-open-workflow-editor', async (_event, payload = {}) => {
  try {
    const proxyUrl = resolveComfyProxyUrlForCatalog({
      proxyUrl: payload?.proxyUrl || '',
      podId: payload?.podId || ''
    });
    const result = await openComfyWorkflowEditorWindow({
      proxyUrl,
      loadSavedEditable: payload?.loadSavedEditable !== false,
      target: payload?.target || 'video',
      workflowUrl: payload?.workflowUrl || ''
    });
    return result;
  } catch (err) {
    return {
      success: false,
      error: String(err?.message || 'Could not open Comfy workflow editor.').trim() || 'Could not open Comfy workflow editor.'
    };
  }
});

ipcMain.handle('runpod-comfy-save-editor-workflow-as-api', async (_event, payload = {}) => {
  try {
    const result = await saveComfyEditorWorkflowAsApi({
      workflowName: payload?.workflowName || '',
      target: payload?.target || 'video'
    });
    return result;
  } catch (err) {
    return {
      success: false,
      error: String(err?.message || 'Could not save Comfy editor workflow as API.').trim() || 'Could not save Comfy editor workflow as API.'
    };
  }
});

ipcMain.handle('runpod-comfy-ensure-workflow-assets', async (_event, payload = {}) => {
  try {
    const result = await ensureComfyWorkflowAssets({
      proxyUrl: payload?.proxyUrl || '',
      workflowTemplate: payload?.workflowTemplate || null,
      workflowName: payload?.workflowName || '',
      workflowPath: payload?.workflowPath || '',
      target: payload?.target || 'video',
      apiKey: payload?.apiKey || '',
      sshKeyPath: payload?.sshKeyPath || '',
      autoDownload: payload?.autoDownload !== false
    });
    return result;
  } catch (err) {
    return {
      success: false,
      error: String(err?.message || 'Could not validate Comfy workflow assets.').trim() || 'Could not validate Comfy workflow assets.'
    };
  }
});

ipcMain.handle('runpod-comfy-generate-image', async (_event, payload = {}) => {
  try {
    const proxyUrl = sanitizeComfyProxyUrl(payload?.proxyUrl || '');
    if (!proxyUrl) return { success: false, error: 'Comfy proxy URL is missing.' };
    const result = await runComfyImageWorkflow({
      proxyUrl,
      promptText: String(payload?.promptText || '').trim(),
      seed: String(payload?.seed || '').trim(),
      historyTimeoutMs: Math.max(120_000, Number(payload?.historyTimeoutMs || 15 * 60_000) || 15 * 60_000)
    });
    return { success: true, ...result };
  } catch (err) {
    return {
      success: false,
      error: String(err?.message || 'Comfy image generation failed.').trim() || 'Comfy image generation failed.'
    };
  }
});

ipcMain.handle('runpod-comfy-list-api-workflows', async (_event, payload = {}) => {
  try {
    const proxyUrl = resolveComfyProxyUrlForCatalog({
      proxyUrl: payload?.proxyUrl || '',
      podId: payload?.podId || ''
    });
    if (!proxyUrl) {
      return {
        success: false,
        workflows: [],
        proxyUrl: '',
        error: 'Comfy proxy URL is unavailable. Connect ComfyUI first.'
      };
    }
    const catalog = await listComfyApiWorkflowTemplates({
      proxyUrl,
      target: String(payload?.target || 'video').trim().toLowerCase() || 'video'
    });
    return {
      success: true,
      proxyUrl,
      workflows: Array.isArray(catalog?.workflows) ? catalog.workflows : [],
      catalogEndpoint: String(catalog?.catalogEndpoint || '').trim(),
      scannedCandidates: Number(catalog?.scannedCandidates || 0) || 0,
      totalCandidates: Number(catalog?.totalCandidates || 0) || 0
    };
  } catch (err) {
    return {
      success: false,
      workflows: [],
      proxyUrl: '',
      error: String(err?.message || 'Could not list Comfy API workflows.').trim() || 'Could not list Comfy API workflows.'
    };
  }
});

ipcMain.handle('runpod-comfy-select-api-workflow', async (_event, payload = {}) => {
  try {
    const proxyUrl = resolveComfyProxyUrlForCatalog({
      proxyUrl: payload?.proxyUrl || '',
      podId: payload?.podId || ''
    });
    if (!proxyUrl) {
      return {
        success: false,
        error: 'Comfy proxy URL is unavailable. Connect ComfyUI first.'
      };
    }
    const target = String(payload?.target || 'video').trim().toLowerCase() || 'video';
    const workflowId = String(payload?.workflowId || payload?.workflowPath || '').trim();
    if (!workflowId) {
      return {
        success: false,
        error: 'Workflow ID is required.'
      };
    }
    if (workflowId === 'persisted://current') {
      const persisted = loadPersistedComfyWorkflowTemplate(target);
      if (!persisted?.template) {
        return {
          success: false,
          error: 'No saved workflow profile found.'
        };
      }
      return {
        success: true,
        proxyUrl,
        workflowId,
        workflowName: String(persisted?.name || '').trim(),
        workflowPath: String(persisted?.path || '').trim(),
        workflowSource: 'persisted'
      };
    }
    const entry = {
      id: workflowId,
      path: workflowId,
      name: String(payload?.workflowName || '').trim(),
      category: String(payload?.workflowCategory || '').trim()
    };
    const loaded = await fetchComfyWorkflowTemplateFromCatalogEntry({
      proxyUrl,
      entry
    });
    const saved = persistComfyWorkflowTemplate({
      workflowTemplate: loaded.template,
      workflowName: loaded.workflowName,
      target
    });
    return {
      success: true,
      proxyUrl,
      workflowId,
      workflowName: String(saved?.name || loaded.workflowName || '').trim(),
      workflowPath: String(saved?.path || '').trim(),
      workflowSource: 'comfy-template'
    };
  } catch (err) {
    return {
      success: false,
      error: String(err?.message || 'Could not select Comfy workflow.').trim() || 'Could not select Comfy workflow.'
    };
  }
});

ipcMain.handle('runpod-start-remote-task', async (event, payload = {}) => {
  const podId = String(payload?.podId || '').trim();
  const label = String(payload?.label || '').trim() || 'remote-task';
  const command = String(payload?.command || '').trim();
  const sshKeyPathRaw = String(payload?.sshKeyPath || '').trim() || '~/.ssh/id_ed25519';
  if (!podId) return { success: false, error: 'Pod ID is required.' };
  if (!command) return { success: false, error: 'Remote command is required.' };
  const sshKeyPath = path.resolve(expandHomePath(sshKeyPathRaw));
  if (!fs.existsSync(sshKeyPath)) {
    return { success: false, error: `SSH key not found: ${sshKeyPath}` };
  }
  const existing = [...activeRunpodRemoteTasks.values()].find(
    (task) => task.podId === podId && task.label === label && task.status === 'running'
  );
  if (existing) {
    return {
      success: false,
      error: `Task "${label}" is already running for pod ${podId}.`,
      taskId: existing.id
    };
  }
  const taskId = `runpod-task-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`;
  const sshArgs = [
    '-o',
    'BatchMode=yes',
    '-o',
    'StrictHostKeyChecking=no',
    '-o',
    'UserKnownHostsFile=/dev/null',
    '-o',
    'ServerAliveInterval=30',
    '-i',
    sshKeyPath,
    `${podId}@ssh.runpod.io`,
    `bash -lc ${quoteShellArg(command)}`
  ];
  const child = spawn('ssh', sshArgs, { stdio: ['ignore', 'pipe', 'pipe'] });
  const task = {
    id: taskId,
    podId,
    label,
    command,
    sshKeyPath,
    status: 'running',
    startedAt: Date.now(),
    webContentsId: Number(event?.sender?.id || 0),
    child
  };
  activeRunpodRemoteTasks.set(taskId, task);
  emitRunpodRemoteTaskEvent(task, { type: 'status', status: 'started', detail: `Started "${label}".` });

  let stdoutBuffer = '';
  let stderrBuffer = '';
  const flush = (source, final = false) => {
    const useStderr = source === 'stderr';
    const parts = (useStderr ? stderrBuffer : stdoutBuffer).split(/\r?\n/);
    const remainder = final ? '' : parts.pop() || '';
    parts
      .map((line) => String(line || '').trimEnd())
      .filter((line) => line)
      .forEach((line) => emitRunpodRemoteTaskEvent(task, { type: source, line }));
    if (useStderr) stderrBuffer = remainder;
    else stdoutBuffer = remainder;
  };

  child.stdout.on('data', (chunk) => {
    stdoutBuffer += chunk.toString();
    flush('stdout', false);
  });
  child.stderr.on('data', (chunk) => {
    stderrBuffer += chunk.toString();
    flush('stderr', false);
  });
  child.on('error', (err) => {
    task.status = 'failed';
    emitRunpodRemoteTaskEvent(task, {
      type: 'status',
      status: 'failed',
      detail: String(err?.message || 'Remote task failed to start.').trim() || 'Remote task failed to start.'
    });
    activeRunpodRemoteTasks.delete(taskId);
  });
  child.on('close', (code, signal) => {
    flush('stdout', true);
    flush('stderr', true);
    const exitCode = Number(code);
    const endedAt = Date.now();
    task.status = exitCode === 0 ? 'success' : 'failed';
    emitRunpodRemoteTaskEvent(task, {
      type: 'status',
      status: task.status,
      exitCode: Number.isFinite(exitCode) ? exitCode : null,
      signal: signal || null,
      durationMs: Math.max(0, endedAt - task.startedAt),
      detail:
        task.status === 'success'
          ? `Task "${label}" finished successfully.`
          : `Task "${label}" failed${Number.isFinite(exitCode) ? ` (exit ${exitCode})` : ''}.`
    });
    activeRunpodRemoteTasks.delete(taskId);
  });
  return { success: true, taskId };
});

ipcMain.handle('runpod-stop-remote-task', async (_event, payload = {}) => {
  const taskId = String(payload?.taskId || '').trim();
  if (!taskId) return { success: false, error: 'Task ID is required.' };
  const task = activeRunpodRemoteTasks.get(taskId);
  if (!task || !task.child) {
    return { success: false, error: `Task "${taskId}" is not running.` };
  }
  try {
    emitRunpodRemoteTaskEvent(task, { type: 'status', status: 'stopping', detail: 'Stopping remote task…' });
    task.child.kill('SIGTERM');
    setTimeout(() => {
      const current = activeRunpodRemoteTasks.get(taskId);
      if (current && current.child && !current.child.killed) {
        try {
          current.child.kill('SIGKILL');
        } catch (_err) {}
      }
    }, 4_000);
    return { success: true };
  } catch (err) {
    return { success: false, error: String(err?.message || 'Could not stop task.').trim() || 'Could not stop task.' };
  }
});

ipcMain.handle('runpod-probe-url', async (_event, payload = {}) => {
  const targetUrl = sanitizeHttpUrl(payload?.url || '');
  if (!targetUrl) return { success: false, error: 'A valid http(s) URL is required.' };
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 12_000);
  try {
    const res = await fetch(targetUrl, {
      method: 'GET',
      redirect: 'follow',
      signal: controller.signal,
      headers: {
        'User-Agent': 'Content-Studio/1.0'
      }
    });
    try {
      await res.body?.cancel();
    } catch (_err) {}
    return {
      success: true,
      ok: res.ok,
      status: Number(res.status || 0),
      finalUrl: String(res.url || targetUrl)
    };
  } catch (err) {
    if (err?.name === 'AbortError') {
      return { success: false, error: 'Probe timed out.' };
    }
    return { success: false, error: String(err?.message || 'Probe failed.').trim() || 'Probe failed.' };
  } finally {
    clearTimeout(timeout);
  }
});

ipcMain.handle('open-external-url', async (_event, payload = {}) => {
  const targetUrl = sanitizeHttpUrl(payload?.url || '');
  if (!targetUrl) return { success: false, error: 'A valid http(s) URL is required.' };
  try {
    await shell.openExternal(targetUrl);
    return { success: true };
  } catch (err) {
    return { success: false, error: String(err?.message || 'Could not open URL.').trim() || 'Could not open URL.' };
  }
});

ipcMain.handle('repo-keyring-status', async () => {
  let loaded = null;
  let loadError = '';
  if (repoKeyringUnlocked) {
    try {
      loaded = loadRepoKeyringPayload(REPO_KEYRING_UNLOCK_CODE);
    } catch (err) {
      repoKeyringUnlocked = false;
      persistRepoKeyringUnlockState(false);
      loadError = String(err?.message || 'Could not load shared keys.').trim();
    }
  }
  return {
    success: !loadError,
    error: loadError,
    exists: fs.existsSync(REPO_KEYRING_FILE),
    unlocked: repoKeyringUnlocked,
    path: REPO_KEYRING_FILE,
    payload: loaded?.payload || null,
    updatedAt: String(loaded?.updatedAt || '').trim()
  };
});

ipcMain.handle('repo-keyring-unlock', async (_event, payload = {}) => {
  const code = String(payload?.code || '').trim();
  if (code !== REPO_KEYRING_UNLOCK_CODE) {
    repoKeyringUnlocked = false;
    persistRepoKeyringUnlockState(false);
    return { success: false, error: 'Incorrect code.' };
  }
  try {
    repoKeyringUnlocked = true;
    persistRepoKeyringUnlockState(true);
    const loaded = loadRepoKeyringPayload(code);
    return {
      success: true,
      payload: loaded?.payload || null,
      updatedAt: String(loaded?.updatedAt || '').trim(),
      exists: !!loaded?.payload
    };
  } catch (err) {
    repoKeyringUnlocked = false;
    persistRepoKeyringUnlockState(false);
    return {
      success: false,
      error: String(err?.message || 'Could not unlock shared keys.').trim() || 'Could not unlock shared keys.'
    };
  }
});

ipcMain.handle('repo-keyring-save', async (_event, payload = {}) => {
  if (!repoKeyringUnlocked) return { success: false, error: 'Unlock the shared key file first.' };
  const nextPayload = payload?.payload && typeof payload.payload === 'object' ? payload.payload : null;
  if (!nextPayload) return { success: false, error: 'A key payload object is required.' };
  try {
    const record = saveRepoKeyringPayload(nextPayload, REPO_KEYRING_UNLOCK_CODE);
    return {
      success: true,
      updatedAt: String(record?.updatedAt || '').trim(),
      path: REPO_KEYRING_FILE
    };
  } catch (err) {
    return {
      success: false,
      error: String(err?.message || 'Could not save shared keys.').trim() || 'Could not save shared keys.'
    };
  }
});

ipcMain.handle('google-drive-auth-start', async (_event, payload = {}) => {
  try {
    const clientId = sanitizeGoogleClientId(payload?.clientId || '');
    const clientSecret = sanitizeGoogleClientSecret(payload?.clientSecret || '');
    if (!clientId) return { success: false, error: 'Missing Google OAuth Client ID.' };

    const { verifier, challenge } = createPkcePair();
    const state = toBase64Url(crypto.randomBytes(24));
    const authResult = await new Promise((resolve, reject) => {
      let done = false;
      let oauthRedirectUri = '';
      let authWindow = null;
      const finish = (err, code = '') => {
        if (done) return;
        done = true;
        try {
          if (authWindow && !authWindow.isDestroyed()) authWindow.close();
        } catch (_err) {}
        try {
          server.close();
        } catch (_err) {}
        if (err) reject(err);
        else resolve({ code, redirectUri: oauthRedirectUri });
      };

      const server = http.createServer((req, res) => {
        try {
          const reqUrl = new URL(req.url || '/', 'http://127.0.0.1');
          if (reqUrl.pathname !== '/oauth2callback') {
            res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
            res.end('Not found');
            return;
          }
          const incomingState = String(reqUrl.searchParams.get('state') || '');
          const error = String(reqUrl.searchParams.get('error') || '');
          const code = String(reqUrl.searchParams.get('code') || '');
          if (error) {
            res.writeHead(400, { 'content-type': 'text/html; charset=utf-8' });
            res.end('<html><body><h3>Google sign-in failed.</h3><p>You can close this tab.</p></body></html>');
            finish(new Error(error));
            return;
          }
          if (!code || incomingState !== state) {
            res.writeHead(400, { 'content-type': 'text/html; charset=utf-8' });
            res.end('<html><body><h3>Invalid OAuth callback.</h3><p>You can close this tab.</p></body></html>');
            finish(new Error('Invalid OAuth callback state/code.'));
            return;
          }
          res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
          res.end('<html><body><h3>Google Drive connected.</h3><p>Return to the app.</p></body></html>');
          finish(null, code);
        } catch (err) {
          finish(err);
        }
      });

      server.listen(0, '127.0.0.1', async () => {
        try {
          const port = server.address()?.port;
          if (!port) throw new Error('Unable to start OAuth callback server.');
          const redirectUri = `http://127.0.0.1:${port}/oauth2callback`;
          oauthRedirectUri = redirectUri;
          const authUrl = new URL('https://accounts.google.com/o/oauth2/v2/auth');
          authUrl.searchParams.set('client_id', clientId);
          authUrl.searchParams.set('redirect_uri', redirectUri);
          authUrl.searchParams.set('response_type', 'code');
          authUrl.searchParams.set('scope', GOOGLE_DRIVE_OAUTH_SCOPE);
          authUrl.searchParams.set('access_type', 'offline');
          authUrl.searchParams.set('prompt', 'select_account consent');
          authUrl.searchParams.set('code_challenge', challenge);
          authUrl.searchParams.set('code_challenge_method', 'S256');
          authUrl.searchParams.set('state', state);
          const targetAuthUrl = authUrl.toString();
          authWindow = new BrowserWindow({
            width: 520,
            height: 760,
            autoHideMenuBar: true,
            title: 'Google Drive Sign In',
            webPreferences: {
              nodeIntegration: false,
              contextIsolation: true,
              sandbox: true
            }
          });
          authWindow.on('closed', () => {
            authWindow = null;
          });
          await authWindow.loadURL(targetAuthUrl);
        } catch (err) {
          finish(err);
        }
      });

      setTimeout(
        () =>
          finish(
            new Error(
              'Google sign-in timed out. If your browser showed an OAuth error page (for example: disabled_client), fix the Google OAuth client and retry.'
            )
          ),
        60 * 1000
      );
    });

    const authCode = String(authResult?.code || '');
    const redirectUri = String(authResult?.redirectUri || '').trim();
    if (!authCode || !redirectUri) return { success: false, error: 'Google OAuth callback was invalid.' };
    const tokenBody = new URLSearchParams({
      client_id: clientId,
      code: String(authCode || ''),
      code_verifier: verifier,
      grant_type: 'authorization_code',
      redirect_uri: redirectUri
    });
    if (clientSecret) tokenBody.set('client_secret', clientSecret);
    const tokenRes = await fetch('https://oauth2.googleapis.com/token', {
      method: 'POST',
      headers: { 'content-type': 'application/x-www-form-urlencoded' },
      body: tokenBody.toString()
    });
    const tokenJson = await tokenRes.json().catch(() => ({}));
    if (!tokenRes.ok || !tokenJson?.access_token) {
      const msg = String(tokenJson?.error_description || tokenJson?.error || `exchange-failed-${tokenRes.status}`);
      return { success: false, error: `Google token exchange failed: ${msg}` };
    }
    googleDriveAuthState = {
      clientId,
      clientSecret,
      accessToken: String(tokenJson.access_token || ''),
      refreshToken: String(tokenJson.refresh_token || ''),
      expiryMs: Date.now() + Math.max(1, Number(tokenJson.expires_in || 3600)) * 1000
    };
    persistGoogleDriveAuthState();
    return { success: true };
  } catch (err) {
    return { success: false, error: err?.message || 'Google Drive connect failed.' };
  }
});

ipcMain.handle('google-drive-auth-status', async (_event, payload = {}) => {
  try {
    const clientId = sanitizeGoogleClientId(payload?.clientId || '');
    const clientSecret = sanitizeGoogleClientSecret(payload?.clientSecret || '');
    if (!clientId) return { success: true, connected: false };
    const sameClient = googleDriveAuthState.clientId === clientId;
    if (clientSecret && googleDriveAuthState.clientSecret !== clientSecret) {
      return { success: true, connected: false };
    }
    const hasToken = !!String(googleDriveAuthState.accessToken || '').trim();
    const hasRefresh = !!String(googleDriveAuthState.refreshToken || '').trim();
    return {
      success: true,
      connected: sameClient && (hasToken || hasRefresh)
    };
  } catch (_err) {
    return { success: true, connected: false };
  }
});

ipcMain.handle('google-drive-list-recent-videos', async (_event, payload = {}) => {
  try {
    const clientId = sanitizeGoogleClientId(payload?.clientId || '');
    const clientSecret = sanitizeGoogleClientSecret(payload?.clientSecret || '');
    const pageSize = Math.max(1, Math.min(100, Number(payload?.pageSize || 40) || 40));
    const token = await ensureGoogleDriveAccessToken(clientId, clientSecret);
    const params = new URLSearchParams({
      pageSize: String(pageSize),
      orderBy: 'createdTime desc',
      q: "trashed=false and mimeType contains 'video/'",
      fields: 'files(id,name,mimeType,createdTime,modifiedTime,size,webViewLink,iconLink,thumbnailLink)'
    });
    const res = await fetch(`https://www.googleapis.com/drive/v3/files?${params.toString()}`, {
      headers: { Authorization: `Bearer ${token}` }
    });
    const json = await res.json().catch(() => ({}));
    if (!res.ok) {
      return { success: false, error: String(json?.error?.message || `Drive list failed (${res.status}).`) };
    }
    return { success: true, files: Array.isArray(json?.files) ? json.files : [] };
  } catch (err) {
    return { success: false, error: err?.message || 'Drive list failed.' };
  }
});

ipcMain.handle('google-drive-download-video', async (_event, payload = {}) => {
  try {
    const clientId = sanitizeGoogleClientId(payload?.clientId || '');
    const clientSecret = sanitizeGoogleClientSecret(payload?.clientSecret || '');
    const fileId = String(payload?.fileId || '').trim();
    if (!fileId) return { success: false, error: 'Missing fileId.' };
    const token = await ensureGoogleDriveAccessToken(clientId, clientSecret);
    const res = await fetch(`https://www.googleapis.com/drive/v3/files/${encodeURIComponent(fileId)}?alt=media`, {
      headers: { Authorization: `Bearer ${token}` }
    });
    if (!res.ok) {
      const txt = await res.text().catch(() => '');
      return { success: false, error: txt || `Drive download failed (${res.status}).` };
    }
    const arr = new Uint8Array(await res.arrayBuffer());
    return {
      success: true,
      name: String(payload?.name || `drive-${fileId}.mp4`),
      mimeType: String(payload?.mimeType || res.headers.get('content-type') || 'video/mp4'),
      data: Array.from(arr)
    };
  } catch (err) {
    return { success: false, error: err?.message || 'Drive download failed.' };
  }
});

const guessMime = (fileName) => {
  const ext = path.extname(fileName || '').toLowerCase();
  if (ext === '.gif') return 'image/gif';
  if (ext === '.png') return 'image/png';
  if (ext === '.jpg' || ext === '.jpeg') return 'image/jpeg';
  if (ext === '.webp') return 'image/webp';
  if (ext === '.svg') return 'image/svg+xml';
  if (ext === '.mp4') return 'video/mp4';
  if (ext === '.mov') return 'video/quicktime';
  if (ext === '.webm') return 'video/webm';
  if (ext === '.mp3') return 'audio/mpeg';
  if (ext === '.wav') return 'audio/wav';
  if (ext === '.m4a') return 'audio/mp4';
  if (ext === '.ogg') return 'audio/ogg';
  if (ext === '.pdf') return 'application/pdf';
  if (ext === '.json') return 'application/json';
  if (ext === '.txt') return 'text/plain';
  if (ext === '.zip') return 'application/zip';
  return 'application/octet-stream';
};

const normalizeUploadPath = (value = '') => {
  const trimmed = String(value || '').replace(/^\/+|\/+$/g, '');
  return trimmed || DEFAULT_UPLOAD_PATH;
};

const sanitizeFileBase = (value = '') =>
  String(value || 'upload')
    .replace(/[^a-zA-Z0-9._-]+/g, '_')
    .replace(/^_+|_+$/g, '')
    .slice(0, 80) || 'upload';

const buildUploadFileName = (originalName = '') => {
  const ext = path.extname(originalName || '');
  const base = sanitizeFileBase(path.basename(originalName || 'upload', ext));
  const unique = `${Date.now()}_${Math.random().toString(16).slice(2)}`;
  return `${base}_${unique}${ext}`;
};

const uploadBuffer = async (buffer, fileName, { apiKey, uploadPath, mime } = {}) => {
  const key = (apiKey || process.env.KIE_API_KEY || '').trim();
  if (!key) {
    throw new Error('Missing Kie API key for upload.');
  }
  const safeUploadPath = normalizeUploadPath(uploadPath);
  const uploadName = buildUploadFileName(fileName || 'upload.bin');
  const contentType = mime || guessMime(fileName);
  const form = new FormData();
  const blob = new Blob([buffer], { type: contentType });
  form.append('file', blob, uploadName);
  form.append('uploadPath', safeUploadPath);
  form.append('fileName', uploadName);

  const res = await fetch(FILE_STREAM_UPLOAD_URL, {
    method: 'POST',
    headers: { Authorization: `Bearer ${key}` },
    body: form
  });

  const text = await res.text();
  let payload = null;
  try {
    payload = text ? JSON.parse(text) : null;
  } catch (_err) {
    payload = null;
  }

  if (!res.ok || !payload?.success) {
    const message = payload?.msg || res.statusText || 'Upload failed';
    throw new Error(`File upload failed: ${message}`);
  }
  const data = payload?.data || {};
  if (!data.downloadUrl) {
    throw new Error('Upload response missing download URL.');
  }
  return { url: data.downloadUrl, remotePath: data.filePath || '', name: data.fileName || uploadName };
};

const uploadFileStream = async (filePath, options = {}) => {
  const fileName = path.basename(filePath);
  const buffer = fs.readFileSync(filePath);
  return uploadBuffer(buffer, fileName, options);
};

ipcMain.handle('upload-files', async (_event, payload = {}) => {
  const isLegacy = Array.isArray(payload);
  const filePaths = isLegacy ? payload : payload.filePaths || [];
  const apiKey = isLegacy ? '' : payload.apiKey || '';
  const uploadPath = isLegacy ? '' : payload.uploadPath || '';
  const results = [];
  for (const filePath of filePaths) {
    try {
      const { url, remotePath, name } = await uploadFileStream(filePath, { apiKey, uploadPath });
      results.push({ path: filePath, url, remotePath, name, success: true });
    } catch (err) {
      results.push({ path: filePath, success: false, error: err.message });
    }
  }
  return results;
});

ipcMain.handle('upload-blobs', async (_event, payload = {}) => {
  const isLegacy = Array.isArray(payload);
  const files = isLegacy ? payload : payload.files || [];
  const apiKey = isLegacy ? '' : payload.apiKey || '';
  const uploadPath = isLegacy ? '' : payload.uploadPath || '';
  const results = [];
  for (const file of files) {
    try {
      const buffer = Buffer.from(file.data);
      const { url, remotePath, name } = await uploadBuffer(buffer, file.name || 'upload.bin', {
        apiKey,
        uploadPath,
        mime: file.type || ''
      });
      results.push({ name: file.name || name, url, remotePath, success: true });
    } catch (err) {
      results.push({ name: file.name, success: false, error: err.message });
    }
  }
  return results;
});

ipcMain.handle('delete-files', async (_event, remotePaths = []) => {
  return remotePaths.map((remotePath) => ({
    path: remotePath,
    success: true,
    skipped: true,
    reason: 'Temporary uploads expire automatically.'
  }));
});

ipcMain.on('renderer-log', (_event, payload = {}) => {
  const { level = 'log', message = '' } = payload;
  const fn = console[level] || console.log;
  fn(`[renderer] ${message}`);
  appendDebugTrace('renderer', message);
});

const runAlignmentScript = async ({ audioPath }) => {
  const scriptPath = path.join(__dirname, 'scripts', 'whisperx_align.py');
  if (!fs.existsSync(scriptPath)) {
    return { success: false, error: 'Alignment script not found.' };
  }

  const runWithPython = (bin) =>
    new Promise((resolve) => {
      const child = spawn(bin, [scriptPath, '--audio', audioPath], {
        stdio: ['ignore', 'pipe', 'pipe']
      });
      let stdout = '';
      let stderr = '';
      child.stdout.on('data', (data) => {
        stdout += data.toString();
      });
      child.stderr.on('data', (data) => {
        stderr += data.toString();
      });
      child.on('error', (err) => resolve({ error: err, stdout, stderr }));
      child.on('close', (code) => resolve({ code, stdout, stderr }));
    });

  let result = await runWithPython('python3');
  if (result?.error && result.error.code === 'ENOENT') {
    result = await runWithPython('python');
  }

  if (result?.error && result.error.code === 'ENOENT') {
    return { success: false, error: 'Python not found. Install python3 to use local alignment.' };
  }
  const raw = (result?.stdout || '').trim();
  if (result?.code && result.code !== 0) {
    if (raw) {
      try {
        const parsed = JSON.parse(raw);
        if (parsed?.error) {
          return { success: false, error: parsed.error };
        }
      } catch (_err) {}
    }
    return { success: false, error: result.stderr || `Alignment failed (code ${result.code}).` };
  }
  if (!raw) {
    return { success: false, error: 'No alignment output received.' };
  }
  try {
    const alignment = JSON.parse(raw);
    return { success: true, alignment };
  } catch (err) {
    return { success: false, error: `Failed to parse alignment JSON. ${err.message}` };
  }
};

ipcMain.handle('persist-blob-file', async (_event, payload = {}) => {
  const { name = 'upload.bin', data = [] } = payload;
  try {
    fs.mkdirSync(CACHE_DIR, { recursive: true });
    const buffer = Buffer.from(data);
    const stamp = Date.now();
    const safeName = name.replace(/[^\w.-]/g, '_');
    const filePath = path.join(CACHE_DIR, `${stamp}-${safeName}`);
    fs.writeFileSync(filePath, buffer);
    return { success: true, path: filePath };
  } catch (err) {
    return { success: false, error: err.message };
  }
});

ipcMain.handle('recover-localstorage-array-snapshot', async (_event, storageKey = '') => {
  try {
    return { success: true, items: recoverLocalStorageArraySnapshot(storageKey) };
  } catch (err) {
    return { success: false, error: err.message || 'Recovery failed.', items: [] };
  }
});

ipcMain.on('load-saved-projects-sync', (event) => {
  try {
    event.returnValue = { success: true, items: loadSavedProjectsFromDisk() };
  } catch (err) {
    event.returnValue = { success: false, error: err.message || 'Load failed.', items: [] };
  }
});

ipcMain.on('persist-saved-projects-sync', (event, projects = []) => {
  try {
    persistSavedProjectsToDisk(projects);
    event.returnValue = { success: true };
  } catch (err) {
    event.returnValue = { success: false, error: err.message || 'Persist failed.' };
  }
});

ipcMain.handle('run-local-alignment', async (_event, payload = {}) => {
  const audioPath = payload.audioPath || '';
  if (!audioPath) return { success: false, error: 'No audio path provided.' };
  if (!fs.existsSync(audioPath)) return { success: false, error: 'Audio file not found.' };
  return runAlignmentScript({ audioPath });
});

ipcMain.handle('read-local-file', async (_event, filePath = '') => {
  if (!filePath) return { success: false, error: 'No file path provided' };
  try {
    const buffer = fs.readFileSync(filePath);
    const mime = guessMime(filePath);
    const dataUrl = `data:${mime};base64,${buffer.toString('base64')}`;
    return { success: true, dataUrl, mime };
  } catch (err) {
    return { success: false, error: err.message };
  }
});

ipcMain.handle('path-exists', async (_event, filePath = '') => {
  if (!filePath) return { success: false, exists: false };
  try {
    return { success: true, exists: fs.existsSync(filePath) };
  } catch (_err) {
    return { success: false, exists: false };
  }
});

ipcMain.handle('cache-remote-file', async (_event, payload = {}) => {
  const { url = '', sceneId = '', kind = 'media' } = payload;
  if (!url) return { success: false, error: 'No URL provided.' };
  try {
    const parsed = new URL(url);
    const extFromPath = path.extname(parsed.pathname || '').replace('.', '').toLowerCase();
    const defaultExt = kind === 'image' ? 'jpg' : 'mp4';
    const ext = extFromPath && /^[a-z0-9]{2,5}$/.test(extFromPath) ? extFromPath : defaultExt;
    fs.mkdirSync(TIKTOK_MEDIA_CACHE_DIR, { recursive: true });
    const safeScene = String(sceneId || kind || 'media').replace(/[^\w.-]+/g, '_');
    const outPath = path.join(TIKTOK_MEDIA_CACHE_DIR, `${safeScene}-${Date.now()}.${ext}`);
    const res = await fetch(url, { redirect: 'follow' });
    if (!res.ok) {
      return { success: false, error: `Download failed (HTTP ${res.status}).` };
    }
    const buffer = Buffer.from(await res.arrayBuffer());
    fs.writeFileSync(outPath, buffer);
    return { success: true, path: outPath };
  } catch (err) {
    return { success: false, error: err.message || 'Cache failed.' };
  }
});

ipcMain.handle('reveal-in-folder', async (_event, filePath = '') => {
  const raw = String(filePath || '').trim();
  if (!raw) return { success: false, error: 'No file path provided.' };
  try {
    let target = raw;
    if (/^file:\/\//i.test(target)) {
      try {
        target = decodeURIComponent(new URL(target).pathname || '');
      } catch (_err) {}
      if (process.platform === 'win32' && /^\/[A-Za-z]:/.test(target)) {
        target = target.slice(1);
      }
    }
    if (!fs.existsSync(target)) {
      return { success: false, error: 'File not found.' };
    }
    shell.showItemInFolder(target);
    return { success: true };
  } catch (err) {
    return { success: false, error: err.message || 'Unable to reveal file.' };
  }
});

ipcMain.handle('split-audio', async (_event, payload = {}) => {
  const audioPath = payload.audioPath || '';
  const segments = Array.isArray(payload.segments) ? payload.segments : [];
  if (!audioPath) return { success: false, error: 'No audio path provided.' };
  if (!fs.existsSync(audioPath)) return { success: false, error: 'Audio file not found.' };
  if (!segments.length) return { success: false, error: 'No segments provided.' };

  const runFfmpeg = (args) =>
    new Promise((resolve, reject) => {
      const proc = spawn('ffmpeg', sanitizeFfmpegArgs(args), { stdio: ['ignore', 'pipe', 'pipe'] });
      let err = '';
      proc.stderr.on('data', (data) => {
        err += data.toString();
      });
      proc.on('error', (error) => reject(error));
      proc.on('close', (code) => {
        if (code === 0) resolve();
        else reject(new Error(err || `ffmpeg exited with ${code}`));
      });
    });

  fs.mkdirSync(TIKTOK_AUDIO_SEGMENTS_CACHE_DIR, { recursive: true });
  const tmpRoot = fs.mkdtempSync(path.join(TIKTOK_AUDIO_SEGMENTS_CACHE_DIR, 'tiktok-audio-'));
  const results = [];
  for (let i = 0; i < segments.length; i += 1) {
    const seg = segments[i] || {};
    const startMs = Number(seg.start_ms || 0);
    const endMs = Number(seg.end_ms || 0);
    const durationMs = Math.max(200, endMs - startMs);
    const startSec = Math.max(0, startMs / 1000);
    const durationSec = Math.max(0.2, durationMs / 1000);
    const id = String(seg.id || `seg-${i + 1}`);
    const safeId = id.replace(/[^\w.-]+/g, '_');
    const outPath = path.join(tmpRoot, `${safeId}.m4a`);
    try {
      await runFfmpeg([
        '-ss',
        String(startSec),
        '-t',
        String(durationSec),
        '-i',
        audioPath,
        '-vn',
        '-c:a',
        'aac',
        '-b:a',
        '192k',
        '-y',
        outPath
      ]);
      results.push({ id, path: outPath, start_ms: startMs, end_ms: endMs, success: true });
    } catch (err) {
      results.push({ id, path: outPath, start_ms: startMs, end_ms: endMs, success: false, error: err.message });
    }
  }

  const failed = results.filter((r) => !r.success);
  if (failed.length) {
    return { success: false, error: `Failed ${failed.length} audio segment(s).`, segments: results };
  }
  return { success: true, segments: results };
});

ipcMain.handle('transcribe-openai-audio', async (_event, payload = {}) => {
  const apiKey = String(payload.apiKey || '').trim();
  const audioPath = String(payload.audioPath || '').trim();
  const model = String(payload.model || 'gpt-4o-mini-transcribe').trim() || 'gpt-4o-mini-transcribe';
  if (!apiKey) return { success: false, error: 'Missing OpenAI API key.' };
  if (!audioPath) return { success: false, error: 'No audio/video path provided.' };
  if (!fs.existsSync(audioPath)) return { success: false, error: 'Audio/video file not found.' };

  try {
    const fileName = path.basename(audioPath);
    const buffer = fs.readFileSync(audioPath);
    const callTranscribe = async ({ responseFormat = 'verbose_json', includeWordTimestamps = false } = {}) => {
      const form = new FormData();
      form.append('file', new Blob([buffer], { type: guessMime(fileName) }), fileName);
      form.append('model', model);
      form.append('response_format', responseFormat);
      if (includeWordTimestamps) {
        form.append('timestamp_granularities[]', 'word');
      }
      const res = await fetch('https://api.openai.com/v1/audio/transcriptions', {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${apiKey}`
        },
        body: form
      });
      const text = await res.text();
      let parsed = {};
      try {
        parsed = text ? JSON.parse(text) : {};
      } catch (_err) {
        parsed = {};
      }
      return {
        ok: res.ok,
        status: res.status,
        parsed,
        error: parsed?.error?.message || `Transcription failed (${res.status})`
      };
    };

    let parsed = {};
    const verboseAttempt = await callTranscribe({ responseFormat: 'verbose_json', includeWordTimestamps: true });
    if (verboseAttempt.ok) {
      parsed = verboseAttempt.parsed || {};
    } else {
      const errMsg = String(verboseAttempt.error || '');
      const needsJsonFallback = /response_format|not compatible|verbose_json/i.test(errMsg);
      if (!needsJsonFallback) {
        return { success: false, error: errMsg || 'Transcription failed.' };
      }
      const jsonAttempt = await callTranscribe({ responseFormat: 'json', includeWordTimestamps: false });
      if (!jsonAttempt.ok) {
        return { success: false, error: String(jsonAttempt.error || errMsg || 'Transcription failed.') };
      }
      parsed = jsonAttempt.parsed || {};
    }
    const transcript = String(parsed?.text || '').trim();
    const wordsRaw = Array.isArray(parsed?.words) ? parsed.words : [];
    const words = wordsRaw
      .map((word, idx) => {
        const textValue = String(word?.word || word?.text || '').trim();
        const start = Number(word?.start ?? word?.start_sec ?? (Number(word?.start_ms) || 0) / 1000);
        const end = Number(word?.end ?? word?.end_sec ?? (Number(word?.end_ms) || 0) / 1000);
        if (!textValue) return null;
        const safeStart = Number.isFinite(start) ? Math.max(0, start) : idx * 0.25;
        const safeEnd = Number.isFinite(end) && end > safeStart ? end : safeStart + 0.25;
        return { word: textValue, start: safeStart, end: safeEnd };
      })
      .filter(Boolean);

    return {
      success: true,
      text: transcript,
      words
    };
  } catch (err) {
    return { success: false, error: err.message || 'Transcription failed.' };
  }
});

ipcMain.handle('render-tiktok-captioned-video', async (_event, payload = {}) => {
  const failCaptionRender = (message, { includePipelineVersion = false } = {}) => {
    const base = String(message || 'Subtitle render failed.').trim() || 'Subtitle render failed.';
    const full = includePipelineVersion ? `[${CAPTION_RENDER_PIPELINE_VERSION}] ${base}` : base;
    return {
      success: false,
      error: full,
      errorCopied: copyTextToClipboardSafe(full)
    };
  };

  const videoPath = String(payload.videoPath || '').trim();
  const wordsRaw = Array.isArray(payload.words) ? payload.words : [];
  const width = Number(payload.width || 1080);
  const height = Number(payload.height || 1920);
  const outputNameRaw = String(payload.outputName || '').trim();
  const renderPlanRaw = payload.renderPlan && typeof payload.renderPlan === 'object' ? payload.renderPlan : null;
  const progressRunId = String(payload.progressRunId || '').trim();
  const progressDurationSecRaw = Number(payload.durationSec || 0);
  if (!videoPath) return failCaptionRender('No source video path provided.');
  if (!fs.existsSync(videoPath)) return failCaptionRender('Source video not found.');
  if (!wordsRaw.length) return failCaptionRender('No timed words provided for subtitle render.');

  const normalizeWord = (value = {}, idx = 0) => {
    const text = String(value?.word || value?.text || '').trim();
    const start = Number(value?.start ?? value?.start_sec ?? (Number(value?.start_ms) || 0) / 1000);
    const end = Number(value?.end ?? value?.end_sec ?? (Number(value?.end_ms) || 0) / 1000);
    if (!text) return null;
    const safeStart = Number.isFinite(start) ? Math.max(0, start) : idx * 0.25;
    const safeEnd = Number.isFinite(end) && end > safeStart ? end : safeStart + 0.25;
    return { word: text, start: safeStart, end: safeEnd };
  };
  const words = wordsRaw.map((word, idx) => normalizeWord(word, idx)).filter(Boolean).sort((a, b) => a.start - b.start);
  if (!words.length) return failCaptionRender('Timed words are empty after normalization.');
  const progressDurationSec = progressDurationSecRaw > 0 ? progressDurationSecRaw : Number(words[words.length - 1]?.end || 0);
  const introOverlayRaw =
    payload.introAvatarOverlay && typeof payload.introAvatarOverlay === 'object' ? payload.introAvatarOverlay : null;
  const parseFileUrlPath = (value = '') => {
    const raw = String(value || '').trim();
    if (!raw) return '';
    if (!/^file:\/\//i.test(raw)) return raw;
    try {
      return decodeURIComponent(new URL(raw).pathname || '');
    } catch (_err) {
      return raw;
    }
  };
  const clampNumeric = (value, min, max, fallback) => {
    const n = Number(value);
    if (!Number.isFinite(n)) return fallback;
    return Math.max(min, Math.min(max, n));
  };
  const introOverlay = (() => {
    if (!introOverlayRaw) return null;
    const rawUrl = String(introOverlayRaw.url || '').trim();
    const parsedUrl = parseFileUrlPath(rawUrl);
    if (!parsedUrl) return null;
    const isHttp = /^https?:\/\//i.test(parsedUrl);
    if (!isHttp && !fs.existsSync(parsedUrl)) return null;
    const parsedMaskPath = parseFileUrlPath(String(introOverlayRaw.maskPath || '').trim());
    const hasMaskPath = !!parsedMaskPath && !/^https?:\/\//i.test(parsedMaskPath) && fs.existsSync(parsedMaskPath);
    const startSec = Math.max(0, Number(introOverlayRaw.startSec || 0));
    const endSec = Math.max(startSec + 0.08, Number(introOverlayRaw.endSec || startSec + 0.8));
    if (endSec <= startSec + 0.05) return null;
    const modeRaw = String(introOverlayRaw.mode || 'greenscreen_black').toLowerCase();
    const mode = modeRaw === 'greenscreen' ? 'greenscreen' : 'greenscreen_black';
    const scale = clampNumeric(introOverlayRaw.scale, 0.18, 0.85, 0.52);
    const centerXPercent = clampNumeric(introOverlayRaw.centerXPercent, 0, 100, 50);
    const marginBottomPercent = clampNumeric(introOverlayRaw.marginBottomPercent, 0, 0.35, 0.03);
    const greenSimilarity = clampNumeric(introOverlayRaw.greenSimilarity, 0.05, 0.45, 0.24);
    const greenBlend = clampNumeric(introOverlayRaw.greenBlend, 0, 0.2, 0.06);
    const blackSimilarity = clampNumeric(introOverlayRaw.blackSimilarity, 0.005, 0.2, 0.04);
    const blackBlend = clampNumeric(introOverlayRaw.blackBlend, 0, 0.12, 0.01);
    const isImage = /\.(png|jpe?g|webp|bmp)$/i.test(String(parsedUrl).split('?')[0] || '');
    const sourceType = String(introOverlayRaw.sourceType || '').trim().toLowerCase();
    const detectForeground = introOverlayRaw.detectForeground !== false && sourceType === 'scene_avatar_video' && !isImage;
    return {
      url: parsedUrl,
      isImage,
      sourceType,
      detectForeground,
      maskPath: hasMaskPath ? parsedMaskPath : '',
      fullFrame: !!introOverlayRaw.fullFrame && hasMaskPath,
      startSec,
      endSec,
      mode,
      scale,
      centerXPercent,
      marginBottomPercent,
      greenSimilarity,
      greenBlend,
      blackSimilarity,
      blackBlend
    };
  })();
  const sendCaptionRenderProgress = (percent = 0, message = '') => {
    if (!progressRunId) return;
    const webContents = _event?.sender;
    if (!webContents || webContents.isDestroyed()) return;
    try {
      webContents.send('tiktok-caption-render-progress', {
        runId: progressRunId,
        percent: Math.max(0, Math.min(100, Number(percent) || 0)),
        message: String(message || '')
      });
    } catch (_err) {}
  };

  const clampStyle = (value, min, max, fallback) => {
    const parsed = Number(value);
    if (!Number.isFinite(parsed)) return fallback;
    return Math.max(min, Math.min(max, parsed));
  };
  const normalizeHex = (value, fallback) => {
    const raw = String(value || '').trim();
    return /^#[0-9a-f]{6}$/i.test(raw) ? raw.toUpperCase() : fallback;
  };
  const normalizeRenderOp = (value = {}, order = 0) => {
    const text = String(value?.text || '').trim();
    const startRaw = Number(value?.start);
    const endRaw = Number(value?.end);
    const xRaw = Number(value?.x);
    const yRaw = Number(value?.y);
    const fontSizeRaw = Number(value?.fontSize);
    if (!text || !Number.isFinite(startRaw) || !Number.isFinite(endRaw)) return null;
    if (!Number.isFinite(xRaw) || !Number.isFinite(yRaw) || !Number.isFinite(fontSizeRaw)) return null;
    const start = Math.max(0, startRaw);
    const end = Math.max(start + 0.04, endRaw);
    const layerRaw = Number(value?.layer);
    const layer = Number.isFinite(layerRaw) ? Math.max(0, Math.min(2, Math.round(layerRaw))) : 0;
    return {
      order: Math.max(0, Number(order) || 0),
      layer,
      text,
      start,
      end,
      x: Math.max(0, xRaw),
      y: Math.max(0, yRaw),
      fontSize: Math.max(12, fontSizeRaw),
      color: normalizeHex(value?.color, '#FFFFFF')
    };
  };
  const renderPlanOpsRaw = Array.isArray(renderPlanRaw?.ops) ? renderPlanRaw.ops : [];
  const renderPlanOps = renderPlanOpsRaw
    .map((entry, idx) => normalizeRenderOp(entry, idx))
    .filter(Boolean);
  const toAssColor = (hex, alpha = 0) => {
    const normalized = normalizeHex(hex, '#FFFFFF').replace('#', '');
    const r = normalized.slice(0, 2);
    const g = normalized.slice(2, 4);
    const b = normalized.slice(4, 6);
    const a = Math.max(0, Math.min(255, Math.round(alpha)));
    return `&H${a.toString(16).padStart(2, '0').toUpperCase()}${b}${g}${r}`;
  };
  const rawStyle = payload.overlayStyle && typeof payload.overlayStyle === 'object' ? payload.overlayStyle : {};
  const chunkOverrides =
    payload.chunkOverrides && typeof payload.chunkOverrides === 'object'
      ? payload.chunkOverrides
      : {};
  const style = {
    fontFamily:
      String(rawStyle.fontFamily || 'Arial')
        .replace(/[\r\n,]/g, ' ')
        .replace(/\s+/g, ' ')
        .trim() || 'Arial',
    fontSize: Math.round(clampStyle(rawStyle.fontSize, 28, 140, 72)),
    textColor: normalizeHex(rawStyle.textColor, '#FFFFFF'),
    highlightColor: normalizeHex(rawStyle.highlightColor, '#FFA500'),
    outlineColor: normalizeHex(rawStyle.outlineColor, '#101010'),
    outlineSize: clampStyle(rawStyle.outlineSize, 0, 14, 7),
    shadow: clampStyle(rawStyle.shadow, 0, 10, 0),
    posXPercent: clampStyle(rawStyle.posXPercent, 5, 95, 50),
    posYPercent: clampStyle(rawStyle.posYPercent, 8, 95, 84),
    boxWidthPercent: Math.round(clampStyle(rawStyle.boxWidthPercent, 20, 95, 70)),
    boxHeightPercent: Math.round(clampStyle(rawStyle.boxHeightPercent, 8, 70, 20)),
    activeWordPop: rawStyle.activeWordPop !== false,
    activeWordScale: clampStyle(rawStyle.activeWordScale, 1, 1.8, 1.25),
    activeTimingOffsetMs: Math.round(clampStyle(rawStyle.activeTimingOffsetMs, -350, 350, 0)),
    bold: rawStyle.bold !== false,
    italic: !!rawStyle.italic
  };
  const posX = Math.max(1, Math.min(Math.round((style.posXPercent / 100) * Math.max(100, Math.round(width))), Math.max(100, Math.round(width)) - 1));
  const posY = Math.max(1, Math.min(Math.round((style.posYPercent / 100) * Math.max(100, Math.round(height))), Math.max(100, Math.round(height)) - 1));
  const boxWidthPx = Math.max(80, Math.round((style.boxWidthPercent / 100) * Math.max(100, Math.round(width))));
  const boxHeightPx = Math.max(44, Math.round((style.boxHeightPercent / 100) * Math.max(100, Math.round(height))));

  const escapeAss = (value = '') =>
    String(value || '')
      .replace(/\\/g, '\\\\')
      .replace(/\{/g, '\\{')
      .replace(/\}/g, '\\}')
      .replace(/\n/g, '\\N');
  const toAssTime = (sec = 0) => {
    const safe = Math.max(0, Number(sec) || 0);
    const h = Math.floor(safe / 3600);
    const m = Math.floor((safe % 3600) / 60);
    const s = Math.floor(safe % 60);
    const cs = Math.floor((safe - Math.floor(safe)) * 100);
    return `${h}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}.${String(cs).padStart(2, '0')}`;
  };
  const chunkWords = () => {
    const chunks = [];
    let current = [];
    let start = Number(words[0]?.start || 0);
    const shouldBreakAfterWord = (word, nextWord, chunkStart, chunkLen) => {
      const text = String(word?.word || '').trim();
      const hasPhrasePunct = /[.!?;,:\u2026]$/.test(text);
      const gapToNext = nextWord ? Number(nextWord.start || 0) - Number(word.end || 0) : 999;
      const span = Number(word.end || 0) - Number(chunkStart || 0);
      if (hasPhrasePunct) return true;
      if (gapToNext >= 0.34) return true;
      if (chunkLen >= 7) return true;
      if (span >= 3.3) return true;
      return false;
    };
    words.forEach((word, idx) => {
      if (!current.length) start = Number(word.start || 0);
      current.push(word);
      const nextWord = words[idx + 1];
      if (shouldBreakAfterWord(word, nextWord, start, current.length)) {
        chunks.push(current);
        current = [];
      }
    });
    if (current.length) chunks.push(current);
    return chunks;
  };
  const buildChunkRenderData = () => {
    const chunksBase = chunkWords();
    const chunks = chunksBase.map((chunk, idx) => {
      const override = String(chunkOverrides[String(idx)] || '').trim();
      if (!override) return chunk;
      const tokens = override.split(/\s+/).map((v) => v.trim()).filter(Boolean);
      if (!tokens.length) return chunk;
      return chunk.map((word, wi) => ({
        ...word,
        word: tokens[Math.min(wi, tokens.length - 1)] || word.word
      }));
    });
    const leadOffsetSec = Number(style.activeTimingOffsetMs || 0) / 1000;
    return chunks.map((chunk) => {
      const wordsShifted = chunk.map((word, idx) => {
        const nextWord = chunk[idx + 1];
        const baseStart = Number(word.start || 0);
        const baseEnd = nextWord
          ? Number(nextWord.start || baseStart + 0.2)
          : Math.max(baseStart + 0.08, Number(word.end || baseStart + 0.2));
        const start = Math.max(0, baseStart - leadOffsetSec);
        const end = Math.max(start + 0.06, baseEnd - leadOffsetSec);
        return {
          word: String(word.word || '').trim(),
          start,
          end
        };
      });
      const filteredWords = wordsShifted.filter((entry) => entry.word);
      const start = Number(filteredWords[0]?.start || 0);
      const end = Math.max(start + 0.08, Number(filteredWords[filteredWords.length - 1]?.end || start + 0.25));
      const text = filteredWords.map((entry) => entry.word).join(' ');
      return {
        start,
        end,
        text,
        words: filteredWords
      };
    });
  };
  const estimateTextWidth = (text = '', fontSize = 72) => {
    const value = String(text || '');
    let widthUnits = 0;
    for (let i = 0; i < value.length; i += 1) {
      const ch = value[i];
      if (/\s/.test(ch)) widthUnits += 0.33;
      else if (/[ilI1.,:;'"`]/.test(ch)) widthUnits += 0.28;
      else if (/[mwMW@#%&]/.test(ch)) widthUnits += 0.9;
      else widthUnits += 0.56;
    }
    return widthUnits * Number(fontSize || 72);
  };
  const layoutChunkForBox = (chunk = {}) => {
    const wordsInChunk = Array.isArray(chunk.words) ? chunk.words.filter((entry) => String(entry.word || '').trim()) : [];
    if (!wordsInChunk.length) return null;

    let fontSize = Math.max(14, Math.round(Number(style.fontSize || 72)));
    let lines = [];
    let lineHeight = Math.max(18, fontSize * 1.22);
    let blockHeight = lineHeight;
    for (let pass = 0; pass < 5; pass += 1) {
      const spaceWidth = estimateTextWidth(' ', fontSize);
      lines = [];
      let current = { words: [], width: 0 };
      wordsInChunk.forEach((entry) => {
        const word = String(entry.word || '').trim();
        if (!word) return;
        const wordWidth = estimateTextWidth(word, fontSize);
        const projected = current.words.length ? current.width + spaceWidth + wordWidth : wordWidth;
        if (current.words.length && projected > boxWidthPx) {
          lines.push(current);
          current = { words: [], width: 0 };
        }
        if (current.words.length) current.width += spaceWidth;
        current.words.push({ ...entry, word, width: wordWidth });
        current.width += wordWidth;
      });
      if (current.words.length) lines.push(current);
      if (!lines.length) break;
      lineHeight = Math.max(18, fontSize * 1.22);
      blockHeight = lineHeight * lines.length;
      if (blockHeight <= boxHeightPx || fontSize <= 14) break;
      const nextSize = Math.max(14, Math.floor(fontSize * Math.max(0.68, boxHeightPx / blockHeight)));
      if (nextSize === fontSize) break;
      fontSize = nextSize;
    }

    if (!lines.length) return null;
    const spaceWidth = estimateTextWidth(' ', fontSize);
    lineHeight = Math.max(18, fontSize * 1.22);
    blockHeight = lineHeight * lines.length;
    const topY = Math.max(0, Math.min(height - lineHeight, posY - blockHeight / 2));
    const lineRecords = lines.map((line, lineIdx) => {
      const lineY = Math.max(0, Math.min(height - lineHeight, topY + lineIdx * lineHeight));
      const lineX = Math.max(0, Math.min(width - 4, posX - line.width / 2));
      let cursorX = lineX;
      const tokens = line.words.map((word, idx) => {
        if (idx > 0) cursorX += spaceWidth;
        const token = {
          word: word.word,
          start: Number(word.start || 0),
          end: Number(word.end || 0),
          width: Number(word.width || 0),
          x: cursorX,
          y: lineY
        };
        cursorX += Number(word.width || 0);
        return token;
      });
      return {
        text: line.words.map((word) => word.word).join(' '),
        x: lineX,
        y: lineY,
        tokens
      };
    });

    return {
      fontSize,
      lines: lineRecords
    };
  };
  const buildAss = () => {
    const chunksBase = chunkWords();
    const chunks = chunksBase.map((chunk, idx) => {
      const override = String(chunkOverrides[String(idx)] || '').trim();
      if (!override) return chunk;
      const tokens = override.split(/\s+/).map((v) => v.trim()).filter(Boolean);
      if (!tokens.length) return chunk;
      return chunk.map((word, wi) => ({
        ...word,
        word: tokens[Math.min(wi, tokens.length - 1)] || word.word
      }));
    });
    const header = [
      '[Script Info]',
      'ScriptType: v4.00+',
      `PlayResX: ${Math.max(100, Math.round(width))}`,
      `PlayResY: ${Math.max(100, Math.round(height))}`,
      '',
      '[V4+ Styles]',
      'Format: Name,Fontname,Fontsize,PrimaryColour,SecondaryColour,OutlineColour,BackColour,Bold,Italic,Underline,StrikeOut,ScaleX,ScaleY,Spacing,Angle,BorderStyle,Outline,Shadow,Alignment,MarginL,MarginR,MarginV,Encoding',
      `Style: Caption,${style.fontFamily},${style.fontSize},${toAssColor(style.textColor, 0)},${toAssColor(style.highlightColor, 0)},${toAssColor(style.outlineColor, 0)},&H64000000,${style.bold ? -1 : 0},${style.italic ? -1 : 0},0,0,100,100,0,0,1,${Number(style.outlineSize).toFixed(1)},${Number(style.shadow).toFixed(1)},5,20,20,20,1`,
      '',
      '[Events]',
      'Format: Layer,Start,End,Style,Name,MarginL,MarginR,MarginV,Effect,Text'
    ];
    const events = [];
    const leadOffsetSec = Number(style.activeTimingOffsetMs || 0) / 1000;
    chunks.forEach((chunk) => {
      chunk.forEach((activeWord, activeIdx) => {
        const nextWord = chunk[activeIdx + 1];
        const baseStart = Number(activeWord.start || 0);
        const baseEnd = nextWord
          ? Number(nextWord.start || baseStart + 0.2)
          : Math.max(baseStart + 0.08, Number(activeWord.end || baseStart + 0.2));
        const start = Math.max(0, baseStart - leadOffsetSec);
        const end = Math.max(start + 0.06, baseEnd - leadOffsetSec);
        const activeFont = Math.max(12, Math.round(style.fontSize * Number(style.activeWordScale || 1.25)));
        const line = chunk
          .map((word, idx) => {
            const safeText = escapeAss(word.word);
            if (idx !== activeIdx) return safeText;
            if (!style.activeWordPop) return `{\\c${toAssColor(style.highlightColor, 0)}}${safeText}{\\rCaption}`;
            return `{\\c${toAssColor(style.highlightColor, 0)}\\fs${activeFont}}${safeText}{\\rCaption}`;
          })
          .join(' ');
        events.push(
          `Dialogue: 0,${toAssTime(start)},${toAssTime(Math.max(start + 0.08, end))},Caption,,0,0,0,,{\\an5\\q2\\blur0.6\\pos(${posX},${posY})}${line}`
        );
      });
    });
    return `${header.concat(events).join('\n')}\n`;
  };
  const escapeDrawtextValue = (value = '') =>
    String(value || '')
      .replace(/\\/g, '\\\\')
      .replace(/:/g, '\\:')
      .replace(/'/g, "\\'")
      .replace(/,/g, '\\,')
      .replace(/;/g, '\\;')
      .replace(/\[/g, '\\[')
      .replace(/\]/g, '\\]')
      .replace(/%/g, '\\%')
      .replace(/\n/g, ' ');
  const escapeDrawtextPath = (value = '') =>
    String(value || '')
      .replace(/\\/g, '\\\\')
      .replace(/:/g, '\\:')
      .replace(/'/g, "\\'")
      .replace(/,/g, '\\,')
      .replace(/;/g, '\\;')
      .replace(/%/g, '\\%');
  const toDrawtextColor = (hex = '#FFFFFF') => `0x${normalizeHex(hex, '#FFFFFF').replace('#', '')}`;
  const toDrawtextColorWithAlpha = (hex = '#FFFFFF', alpha = 1) => {
    const safeAlpha = Math.max(0, Math.min(1, Number(alpha)));
    return `${toDrawtextColor(hex)}@${safeAlpha.toFixed(3)}`;
  };
  let drawtextTextFileCounter = 0;
  const buildDrawtextFilterFromPlan = ({ includeFont = true } = {}) => {
    if (!renderPlanOps.length) return null;
    const orderedOps = [...renderPlanOps].sort((a, b) => {
      const layerDelta = Number(a.layer || 0) - Number(b.layer || 0);
      if (layerDelta !== 0) return layerDelta;
      const orderDelta = Number(a.order || 0) - Number(b.order || 0);
      if (orderDelta !== 0) return orderDelta;
      return Number(a.start || 0) - Number(b.start || 0);
    });
    const borderWidth = Math.max(0, Number(style.outlineSize || 0));
    const shadowPx = Math.max(0, Math.round(Number(style.shadow || 0)));
    const fontSuffix = style.bold && style.italic ? ' Bold Italic' : style.bold ? ' Bold' : style.italic ? ' Italic' : '';
    const fontName = escapeDrawtextValue(`${style.fontFamily || 'Sans'}${fontSuffix}`);
    const fontPart = includeFont ? `font='${fontName}':` : '';
    const writeTextFile = (text = '') => {
      const textFilePath = path.join(tmpRoot, `caption-plan-line-${drawtextTextFileCounter++}.txt`);
      fs.writeFileSync(textFilePath, String(text || ''), 'utf8');
      return escapeDrawtextPath(textFilePath);
    };
    let label = 0;
    const filters = [];
    const pushPass = ({
      safePath = '',
      fontSize = 72,
      color = '#FFFFFF',
      colorRaw = '',
      x = 0,
      y = 0,
      start = 0,
      end = 0.1,
      border = 0,
      shadow = 0
    }) => {
      const inLabel = label;
      const outLabel = label + 1;
      const entry =
        `[v${inLabel}]drawtext=` +
        fontPart +
        `textfile='${safePath}':` +
        `fontsize=${Math.max(12, Math.round(fontSize || 72))}:` +
        `fontcolor=${colorRaw || toDrawtextColor(color)}:` +
        `x=${Math.max(0, Number(x || 0)).toFixed(2)}:` +
        `y=${Math.max(0, Number(y || 0)).toFixed(2)}:` +
        `borderw=${Math.max(0, Number(border || 0)).toFixed(1)}:` +
        `bordercolor=${toDrawtextColor(style.outlineColor)}:` +
        `shadowx=${Math.max(0, Math.round(Number(shadow || 0)))}:` +
        `shadowy=${Math.max(0, Math.round(Number(shadow || 0)))}:` +
        `shadowcolor=${toDrawtextColor(style.outlineColor)}:` +
        `enable='between(t\\,${Number(start || 0).toFixed(3)}\\,${Number(end || 0).toFixed(3)})'` +
        `[v${outLabel}]`;
      filters.push(entry);
      label = outLabel;
    };
    orderedOps.forEach((op) => {
      const safePath = writeTextFile(op.text);
      const start = Number(op.start || 0);
      const end = Number(op.end || start + 0.08);
      const x = Number(op.x || 0);
      const y = Number(op.y || 0);
      const fontSize = Math.max(12, Number(op.fontSize || 72));
      // Draw the outline pass first, then fill on top so the outline stays outside the glyph.
      if (borderWidth > 0) {
        pushPass({
          safePath,
          fontSize,
          colorRaw: toDrawtextColorWithAlpha(style.outlineColor, 0),
          x,
          y,
          start,
          end,
          border: borderWidth,
          shadow: 0
        });
      }
      pushPass({
        safePath,
        fontSize,
        color: op.color,
        x,
        y,
        start,
        end,
        border: 0,
        shadow: shadowPx
      });
    });
    if (!filters.length) return null;
    return {
      expr: filters.join(';'),
      lastLabel: label
    };
  };
  const buildDrawtextFilter = ({ includeFont = true } = {}) => {
    const chunks = buildChunkRenderData().filter((chunk) => String(chunk.text || '').trim());
    if (!chunks.length) return null;
    const borderWidth = Number(style.outlineSize || 0);
    const shadowPx = Math.max(0, Math.round(Number(style.shadow || 0)));
    const fontSuffix = style.bold && style.italic ? ' Bold Italic' : style.bold ? ' Bold' : style.italic ? ' Italic' : '';
    const fontName = escapeDrawtextValue(`${style.fontFamily || 'Sans'}${fontSuffix}`);
    const fontPart = includeFont ? `font='${fontName}':` : '';
    const writeTextFile = (text = '') => {
      const textFilePath = path.join(tmpRoot, `caption-line-${drawtextTextFileCounter++}.txt`);
      fs.writeFileSync(textFilePath, String(text || ''), 'utf8');
      return escapeDrawtextPath(textFilePath);
    };
    let label = 0;
    const filters = [];
    const pushDrawtextFilter = ({
      text = '',
      start = 0,
      end = 0.1,
      x = 0,
      y = 0,
      fontSize = 72,
      color = '#FFFFFF',
      colorRaw = '',
      boldPass = false,
      border = borderWidth,
      shadow = shadowPx,
      borderColor = style.outlineColor,
      shadowColor = style.outlineColor
    }) => {
      const safePath = writeTextFile(text);
      const safeStart = Math.max(0, Number(start || 0));
      const safeEnd = Math.max(safeStart + 0.04, Number(end || safeStart + 0.1));
      const inLabel = label;
      const outLabel = label + 1;
      const dx = boldPass ? 1 : 0;
      const entry =
        `[v${inLabel}]drawtext=` +
        fontPart +
        `textfile='${safePath}':` +
        `fontsize=${Math.max(12, Math.round(fontSize || 72))}:` +
        `fontcolor=${colorRaw || toDrawtextColor(color)}:` +
        `x=${Math.max(0, Number(x || 0) + dx).toFixed(2)}:` +
        `y=${Math.max(0, Number(y || 0)).toFixed(2)}:` +
        `borderw=${Math.max(0, Number(border || 0)).toFixed(1)}:` +
        `bordercolor=${toDrawtextColor(borderColor)}:` +
        `shadowx=${Math.max(0, Math.round(Number(shadow || 0)))}:` +
        `shadowy=${Math.max(0, Math.round(Number(shadow || 0)))}:` +
        `shadowcolor=${toDrawtextColor(shadowColor)}:` +
        `enable='between(t\\,${safeStart.toFixed(3)}\\,${safeEnd.toFixed(3)})'` +
        `[v${outLabel}]`;
      filters.push(entry);
      label = outLabel;
    };
    const pushStyledText = ({
      text = '',
      start = 0,
      end = 0.1,
      x = 0,
      y = 0,
      fontSize = 72,
      color = '#FFFFFF'
    }) => {
      if (borderWidth > 0) {
        pushDrawtextFilter({
          text,
          start,
          end,
          x,
          y,
          fontSize,
          colorRaw: toDrawtextColorWithAlpha(style.outlineColor, 0),
          border: borderWidth,
          shadow: 0,
          boldPass: false
        });
      }
      pushDrawtextFilter({
        text,
        start,
        end,
        x,
        y,
        fontSize,
        color,
        border: 0,
        shadow: shadowPx,
        boldPass: false
      });
    };

    chunks.forEach((chunk) => {
      const layout = layoutChunkForBox(chunk);
      if (!layout || !Array.isArray(layout.lines) || !layout.lines.length) return;
      const chunkStart = Number(chunk.start || 0);
      const chunkEnd = Number(chunk.end || chunkStart + 0.2);
      layout.lines.forEach((line) => {
        pushStyledText({
          text: line.text,
          start: chunkStart,
          end: chunkEnd,
          x: line.x,
          y: line.y,
          fontSize: layout.fontSize,
          color: style.textColor
        });

        line.tokens.forEach((token) => {
          const activeFontSize = style.activeWordPop
            ? Math.max(12, Math.round(layout.fontSize * Number(style.activeWordScale || 1.25)))
            : layout.fontSize;
          const activeTokenWidth = estimateTextWidth(token.word, activeFontSize);
          const x = Number(token.x || 0) - Math.max(0, (activeTokenWidth - Number(token.width || 0)) / 2);
          const y = Number(token.y || 0) - Math.max(0, (activeFontSize - layout.fontSize) / 2);
          pushStyledText({
            text: token.word,
            start: token.start,
            end: token.end,
            x,
            y,
            fontSize: activeFontSize,
            color: style.highlightColor
          });
        });
      });
    });

    if (!filters.length) return null;
    return {
      expr: filters.join(';'),
      lastLabel: label
    };
  };

  const downloadsDir = app.getPath('downloads');
  const outputSafeBase =
    outputNameRaw.replace(/[^\w.-]+/g, '-').replace(/\.mp4$/i, '') || `tiktok-subtitles-${Date.now()}`;
  const outputPath = path.join(downloadsDir, `${outputSafeBase}.mp4`);
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'tiktok-caption-'));
  let introOverlayPrepared = introOverlay;

  const runFfmpeg = (args) =>
    new Promise((resolve, reject) => {
      const proc = spawn('ffmpeg', sanitizeFfmpegArgs(args), { stdio: ['ignore', 'pipe', 'pipe'] });
      let err = '';
      let maxSentPercent = 0;
      const parseFfmpegTimestampSec = (line = '') => {
        const match = String(line).match(/time=(\d+):(\d+):(\d+(?:\.\d+)?)/);
        if (!match) return null;
        const h = Number(match[1] || 0);
        const m = Number(match[2] || 0);
        const s = Number(match[3] || 0);
        if (![h, m, s].every(Number.isFinite)) return null;
        return h * 3600 + m * 60 + s;
      };
      proc.stderr.on('data', (data) => {
        const text = data.toString();
        err += text;
        if (progressDurationSec > 0) {
          const lines = text.split(/[\r\n]+/);
          lines.forEach((line) => {
            const timeSec = parseFfmpegTimestampSec(line);
            if (!Number.isFinite(timeSec)) return;
            const percent = Math.max(0, Math.min(99, Math.round((timeSec / progressDurationSec) * 100)));
            if (percent > maxSentPercent) {
              maxSentPercent = percent;
              sendCaptionRenderProgress(percent, 'Rendering captions');
            }
          });
        }
      });
      proc.on('error', (error) => reject(error));
      proc.on('close', (code) => {
        if (code === 0) {
          sendCaptionRenderProgress(100, 'Completed');
          resolve();
        }
        else reject(new Error(err || `ffmpeg exited with ${code}`));
      });
    });

  try {
    if (introOverlayPrepared && /^https?:\/\//i.test(String(introOverlayPrepared.url || ''))) {
      sendCaptionRenderProgress(2, 'Caching remote intro source');
      const extMatch = String(introOverlayPrepared.url).match(/\.([a-z0-9]{2,6})(?:\?|$)/i);
      const ext = extMatch ? `.${extMatch[1].toLowerCase()}` : '.mp4';
      const cachedIntroPath = path.join(tmpRoot, `intro-remote-${Date.now()}${ext}`);
      await downloadRemoteMediaToFile(introOverlayPrepared.url, cachedIntroPath);
      introOverlayPrepared = {
        ...introOverlayPrepared,
        url: cachedIntroPath
      };
      sendCaptionRenderProgress(3, 'Remote intro source cached');
    }
    if (
      introOverlayPrepared &&
      !introOverlayPrepared.isImage &&
      !!introOverlayPrepared.detectForeground &&
      !!String(introOverlayPrepared.url || '').trim()
    ) {
      sendCaptionRenderProgress(3, 'Extracting avatar foreground for intro mask');
      const extractedPath = path.join(tmpRoot, `intro-foreground-${Date.now()}.mp4`);
      const maskPath = path.join(tmpRoot, `intro-foreground-mask-${Date.now()}.mp4`);
      const extraction = await runAvatarForegroundExtraction({
        inputPath: introOverlayPrepared.url,
        outputPath: extractedPath,
        maskOutputPath: maskPath,
        startSec: introOverlayPrepared.startSec,
        endSec: introOverlayPrepared.endSec
      });
      const clippedDuration = Math.max(0.2, Number(introOverlayPrepared.endSec || 0) - Number(introOverlayPrepared.startSec || 0));
      introOverlayPrepared = {
        ...introOverlayPrepared,
        url: extraction.colorPath,
        maskPath: extraction.maskPath || '',
        startSec: 0,
        endSec: clippedDuration,
        mode: 'alphamask',
        fullFrame: true
      };
      if (!introOverlayPrepared.maskPath) {
        throw new Error('Foreground extraction did not produce a usable alpha mask for intro overlay.');
      }
      sendCaptionRenderProgress(6, 'Foreground extraction complete');
    }
    if (!renderPlanOps.length) {
      return failCaptionRender('Render plan is missing. Regenerate transcript and try again.', {
        includePipelineVersion: true
      });
    }
    const drawtextFilterPreferred = buildDrawtextFilterFromPlan({ includeFont: true });
    const drawtextFilterFallback = buildDrawtextFilterFromPlan({ includeFont: false });
    const filterCandidates = [drawtextFilterPreferred, drawtextFilterFallback].filter(
      (entry) => entry && typeof entry.expr === 'string' && entry.expr.trim()
    );
    if (!filterCandidates.length) {
      return failCaptionRender('Drawtext filter could not be built from the live preview plan.', {
        includePipelineVersion: true
      });
    }
    const buildEncoderArgs = (encoder = '') => {
      if (encoder === 'libx264') {
        return ['-c:v', 'libx264', '-crf', '20'];
      }
      if (encoder === 'libopenh264') {
        return ['-c:v', 'libopenh264', '-b:v', '4M'];
      }
      if (encoder === 'mpeg4') {
        return ['-c:v', 'mpeg4', '-q:v', '4'];
      }
      return ['-c:v', 'libx264', '-crf', '20'];
    };
    const writeFilterScript = (filterSpec = null, { useIntroOverlay = false } = {}) => {
      const scriptPath = path.join(tmpRoot, `filter-${Date.now()}-${Math.random().toString(36).slice(2)}.txt`);
      const filterExpr = String(filterSpec?.expr || '');
      const maxLabel = Math.max(0, Number(filterSpec?.lastLabel || 0));
      const safeStart = Number(introOverlayPrepared?.startSec || 0);
      const safeEnd = Number(introOverlayPrepared?.endSec || safeStart + 0.8);
      const shouldOverlayIntro = !!(useIntroOverlay && introOverlayPrepared && introOverlayPrepared.url);
      const chain = shouldOverlayIntro
        ? (() => {
            if (introOverlayPrepared.fullFrame && introOverlayPrepared.maskPath) {
              return (
                `[0:v]null[v0];${filterExpr};` +
                `[1:v]trim=start=${safeStart.toFixed(3)}:end=${safeEnd.toFixed(3)},setpts=PTS-STARTPTS,format=rgba[intro_color];` +
                `[2:v]trim=start=${safeStart.toFixed(3)}:end=${safeEnd.toFixed(3)},setpts=PTS-STARTPTS,format=gray[intro_mask];` +
                `[intro_color][intro_mask]alphamerge[intro_ovl];` +
                `[v${maxLabel}][intro_ovl]overlay=0:0:format=auto:enable='between(t,${safeStart.toFixed(3)},${safeEnd.toFixed(3)})'[vout]`
              );
            }
            const overlayW = Math.max(80, Math.round(width * Number(introOverlayPrepared.scale || 0.52)));
            const xCenter = Math.max(0, Math.min(100, Number(introOverlayPrepared.centerXPercent || 50)));
            const marginBottomPx = Math.max(0, Math.round(height * Number(introOverlayPrepared.marginBottomPercent || 0.03)));
            const overlayXExpr = `(W*${(xCenter / 100).toFixed(4)})-overlay_w/2`;
            const overlayYExpr = `${Math.max(0, Math.round(height))}-overlay_h-${marginBottomPx}`;
            const keyFilter =
              introOverlayPrepared.mode === 'greenscreen'
                ? `colorkey=0x00FF00:${Number(introOverlayPrepared.greenSimilarity || 0.24).toFixed(3)}:${Number(
                    introOverlayPrepared.greenBlend || 0.06
                  ).toFixed(3)}`
                : `colorkey=0x00FF00:${Number(introOverlayPrepared.greenSimilarity || 0.24).toFixed(3)}:${Number(
                    introOverlayPrepared.greenBlend || 0.06
                  ).toFixed(3)},colorkey=0x000000:${Number(introOverlayPrepared.blackSimilarity || 0.04).toFixed(3)}:${Number(
                    introOverlayPrepared.blackBlend || 0.01
                  ).toFixed(3)}`;
            return (
              `[0:v]null[v0];${filterExpr};` +
              `[1:v]scale=${overlayW}:-1,format=rgba,${keyFilter}[intro_ovl];` +
              `[v${maxLabel}][intro_ovl]overlay=${overlayXExpr}:${overlayYExpr}:format=auto:enable='between(t,${safeStart.toFixed(
                3
              )},${safeEnd.toFixed(3)})'[vout]`
            );
          })()
        : `[0:v]null[v0];${filterExpr};[v${maxLabel}]null[vout]`;
      fs.writeFileSync(scriptPath, chain, 'utf8');
      return scriptPath;
    };

    const tryEncoders = async ({ audioMode = 'copy' } = {}) => {
      const encoders = ['libx264', 'libopenh264', 'mpeg4'];
      let lastErr = null;
      let introOverlayApplied = false;
      const overlayAttempts = introOverlayPrepared ? [true, false] : [false];
      for (const filterSpec of filterCandidates) {
        for (const useIntroOverlay of overlayAttempts) {
          const filterScript = writeFilterScript(filterSpec, { useIntroOverlay });
          for (const enc of encoders) {
            try {
              const args = ['-i', videoPath];
              if (useIntroOverlay && introOverlayPrepared?.url) {
                if (introOverlayPrepared.isImage) args.push('-loop', '1', '-i', introOverlayPrepared.url);
                else args.push('-stream_loop', '-1', '-i', introOverlayPrepared.url);
                if (introOverlayPrepared.fullFrame && introOverlayPrepared.maskPath) {
                  args.push('-stream_loop', '-1', '-i', introOverlayPrepared.maskPath);
                }
              }
              args.push(
                '-filter_complex_script',
                filterScript,
                '-map',
                '[vout]',
                '-map',
                '0:a?',
                ...buildEncoderArgs(enc),
                '-pix_fmt',
                'yuv420p'
              );
              if (audioMode === 'copy') {
                args.push('-c:a', 'copy');
              } else {
                args.push('-c:a', 'aac', '-b:a', '192k');
              }
              args.push('-movflags', '+faststart', '-y', outputPath);
              await runFfmpeg(args);
              introOverlayApplied = !!useIntroOverlay;
              return { introOverlayApplied };
            } catch (err) {
              lastErr = err;
            }
          }
        }
      }
      if (lastErr) throw lastErr;
      throw new Error('No compatible encoder available for caption render.');
    };
    let introOverlayApplied = false;
    try {
      const copyResult = await tryEncoders({ audioMode: 'copy' });
      introOverlayApplied = !!copyResult?.introOverlayApplied;
    } catch (_err) {
      const aacResult = await tryEncoders({ audioMode: 'aac' });
      introOverlayApplied = !!aacResult?.introOverlayApplied;
    }
    return {
      success: true,
      path: outputPath,
      words: words.length,
      overlayStyle: style,
      introOverlayApplied,
      pipelineVersion: CAPTION_RENDER_PIPELINE_VERSION
    };
  } catch (err) {
    return failCaptionRender(err.message || 'Subtitle render failed.', {
      includePipelineVersion: true
    });
  } finally {
    try {
      fs.rmSync(tmpRoot, { recursive: true, force: true });
    } catch (_err) {}
  }
});

ipcMain.handle('combine-tiktok-caption-intro-mask', async (_event, payload = {}) => {
  const failCombine = (message, { includePipelineVersion = false } = {}) => {
    const base = String(message || 'Step 9 combine failed.').trim() || 'Step 9 combine failed.';
    const full = includePipelineVersion ? `[${CAPTION_RENDER_PIPELINE_VERSION}] ${base}` : base;
    return {
      success: false,
      error: full,
      errorCopied: copyTextToClipboardSafe(full)
    };
  };

  const parseFileUrlPath = (value = '') => {
    const raw = String(value || '').trim();
    if (!raw) return '';
    if (!/^file:\/\//i.test(raw)) return raw;
    try {
      return decodeURIComponent(new URL(raw).pathname || '');
    } catch (_err) {
      return raw;
    }
  };

  const videoPath = parseFileUrlPath(payload.videoPath);
  const overlayColorPath = parseFileUrlPath(payload.overlayColorPath || payload.colorPath || '');
  const overlayMaskPath = parseFileUrlPath(payload.overlayMaskPath || payload.maskPath || '');
  if (!videoPath) return failCombine('No caption video path provided.');
  if (!overlayColorPath || !overlayMaskPath) return failCombine('Masked overlay inputs are missing.');
  if (!fs.existsSync(videoPath)) return failCombine('Caption video not found.');
  if (!fs.existsSync(overlayColorPath)) return failCombine('Masked color video not found.');
  if (!fs.existsSync(overlayMaskPath)) return failCombine('Masked alpha mask video not found.');

  const startSec = Math.max(0, Number(payload.startSec || 0));
  const endSec = Math.max(startSec + 0.08, Number(payload.endSec || startSec + 0.8));
  const outputNameRaw = String(payload.outputName || '').trim();
  const progressRunId = String(payload.progressRunId || '').trim();
  const sendCombineProgress = (percent = 0, message = '') => {
    if (!progressRunId) return;
    const webContents = _event?.sender;
    if (!webContents || webContents.isDestroyed()) return;
    try {
      webContents.send('tiktok-caption-render-progress', {
        runId: progressRunId,
        percent: Math.max(0, Math.min(100, Number(percent) || 0)),
        message: String(message || '')
      });
    } catch (_err) {}
  };

  const probeDurationSec = (targetPath = '') =>
    new Promise((resolve) => {
      if (!targetPath || !fs.existsSync(targetPath)) {
        resolve(0);
        return;
      }
      let out = '';
      const proc = spawn(
        'ffprobe',
        ['-v', 'error', '-show_entries', 'format=duration', '-of', 'default=noprint_wrappers=1:nokey=1', targetPath],
        { stdio: ['ignore', 'pipe', 'ignore'] }
      );
      proc.stdout.on('data', (chunk) => {
        out += String(chunk || '');
      });
      proc.on('error', () => resolve(0));
      proc.on('close', () => {
        const value = Number(String(out || '').trim().split('\n').pop() || 0);
        resolve(Number.isFinite(value) && value > 0 ? value : 0);
      });
    });
  const probeResolution = (targetPath = '') =>
    new Promise((resolve) => {
      if (!targetPath || !fs.existsSync(targetPath)) {
        resolve({ width: 0, height: 0 });
        return;
      }
      let out = '';
      const proc = spawn(
        'ffprobe',
        [
          '-v',
          'error',
          '-select_streams',
          'v:0',
          '-show_entries',
          'stream=width,height',
          '-of',
          'csv=p=0:s=x',
          targetPath
        ],
        { stdio: ['ignore', 'pipe', 'ignore'] }
      );
      proc.stdout.on('data', (chunk) => {
        out += String(chunk || '');
      });
      proc.on('error', () => resolve({ width: 0, height: 0 }));
      proc.on('close', () => {
        const raw = String(out || '').trim().split('\n').pop() || '';
        const [wRaw, hRaw] = raw.split('x');
        const width = Number(wRaw || 0);
        const height = Number(hRaw || 0);
        resolve({
          width: Number.isFinite(width) && width > 0 ? Math.round(width) : 0,
          height: Number.isFinite(height) && height > 0 ? Math.round(height) : 0
        });
      });
    });

  const durationSecFromPayload = Number(payload.durationSec || 0);
  const durationSec =
    durationSecFromPayload > 0 ? durationSecFromPayload : await probeDurationSec(videoPath);
  const baseRes = await probeResolution(videoPath);
  const colorRes = await probeResolution(overlayColorPath);
  const maskRes = await probeResolution(overlayMaskPath);
  const baseW = Math.max(2, Number(baseRes.width || 0));
  const baseH = Math.max(2, Number(baseRes.height || 0));
  if (!baseW || !baseH) {
    return failCombine('Could not read caption video dimensions for combine.');
  }

  const downloadsDir = app.getPath('downloads');
  const outputSafeBase =
    outputNameRaw.replace(/[^\w.-]+/g, '-').replace(/\.mp4$/i, '') || `tiktok-step9-combined-${Date.now()}`;
  const outputPath = path.join(downloadsDir, `${outputSafeBase}.mp4`);
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'tiktok-caption-combine-'));

  const buildEncoderArgs = (encoder = '') => {
    if (encoder === 'libx264') {
      return ['-c:v', 'libx264', '-crf', '20'];
    }
    if (encoder === 'libopenh264') {
      return ['-c:v', 'libopenh264', '-b:v', '4M'];
    }
    if (encoder === 'mpeg4') {
      return ['-c:v', 'mpeg4', '-q:v', '4'];
    }
    return ['-c:v', 'libx264', '-crf', '20'];
  };

  const writeFilterScript = () => {
    const scriptPath = path.join(tmpRoot, `combine-filter-${Date.now()}-${Math.random().toString(36).slice(2)}.txt`);
    const chain =
      `[0:v]format=rgba[base];` +
      `[1:v]trim=start=${startSec.toFixed(3)}:end=${endSec.toFixed(3)},setpts=PTS-STARTPTS,format=rgba,scale=${baseW}:${baseH}:flags=lanczos[intro_color];` +
      `[2:v]trim=start=${startSec.toFixed(3)}:end=${endSec.toFixed(3)},setpts=PTS-STARTPTS,format=gray,scale=${baseW}:${baseH}:flags=neighbor[intro_mask];` +
      `[intro_color][intro_mask]alphamerge[intro_ovl];` +
      `[base][intro_ovl]overlay=0:0:format=auto:enable='between(t,${startSec.toFixed(3)},${endSec.toFixed(3)})'[vout]`;
    fs.writeFileSync(scriptPath, chain, 'utf8');
    return scriptPath;
  };

  const runFfmpeg = (args) =>
    new Promise((resolve, reject) => {
      const proc = spawn('ffmpeg', sanitizeFfmpegArgs(args), { stdio: ['ignore', 'pipe', 'pipe'] });
      let err = '';
      let maxSentPercent = 0;
      proc.stderr.on('data', (data) => {
        const text = String(data || '');
        err += text;
        if (durationSec > 0) {
          const lines = text.split(/[\r\n]+/);
          lines.forEach((line) => {
            const match = String(line).match(/time=(\d+):(\d+):(\d+(?:\.\d+)?)/);
            if (!match) return;
            const h = Number(match[1] || 0);
            const m = Number(match[2] || 0);
            const s = Number(match[3] || 0);
            if (![h, m, s].every(Number.isFinite)) return;
            const timeSec = h * 3600 + m * 60 + s;
            const percent = Math.max(0, Math.min(99, Math.round((timeSec / durationSec) * 100)));
            if (percent > maxSentPercent) {
              maxSentPercent = percent;
              sendCombineProgress(percent, 'Combining caption + intro mask');
            }
          });
        }
      });
      proc.on('error', (error) => reject(error));
      proc.on('close', (code) => {
        if (code === 0) {
          sendCombineProgress(100, 'Completed');
          resolve();
        } else {
          reject(new Error(err || `ffmpeg exited with ${code}`));
        }
      });
    });

  try {
    sendCombineProgress(2, 'Preparing combine pipeline');
    sendCombineProgress(
      3,
      `Dimensions base=${baseW}x${baseH} color=${Math.max(0, Number(colorRes.width || 0))}x${Math.max(
        0,
        Number(colorRes.height || 0)
      )} mask=${Math.max(0, Number(maskRes.width || 0))}x${Math.max(0, Number(maskRes.height || 0))}`
    );
    const filterScript = writeFilterScript();
    const encoders = ['libx264', 'libopenh264', 'mpeg4'];
    const tryEncoders = async ({ audioMode = 'copy' } = {}) => {
      let lastErr = null;
      for (const enc of encoders) {
        try {
          const args = [
            '-i',
            videoPath,
            '-stream_loop',
            '-1',
            '-i',
            overlayColorPath,
            '-stream_loop',
            '-1',
            '-i',
            overlayMaskPath,
            '-filter_complex_script',
            filterScript,
            '-map',
            '[vout]',
            '-map',
            '0:a?',
            ...buildEncoderArgs(enc),
            '-pix_fmt',
            'yuv420p'
          ];
          if (audioMode === 'copy') args.push('-c:a', 'copy');
          else args.push('-c:a', 'aac', '-b:a', '192k');
          args.push('-movflags', '+faststart', '-y', outputPath);
          sendCombineProgress(6, `Encoding with ${enc}`);
          await runFfmpeg(args);
          return;
        } catch (err) {
          lastErr = err;
        }
      }
      throw lastErr || new Error('No compatible encoder available for combine pass.');
    };
    try {
      await tryEncoders({ audioMode: 'copy' });
    } catch (_err) {
      await tryEncoders({ audioMode: 'aac' });
    }
    return {
      success: true,
      path: outputPath,
      pipelineVersion: CAPTION_RENDER_PIPELINE_VERSION
    };
  } catch (err) {
    return failCombine(err?.message || 'Step 9 combine failed.', { includePipelineVersion: true });
  } finally {
    try {
      fs.rmSync(tmpRoot, { recursive: true, force: true });
    } catch (_err) {}
  }
});

ipcMain.handle('render-tiktok-intro-zoom-video', async (_event, payload = {}) => {
  const failZoom = (message, { includePipelineVersion = false } = {}) => {
    const base = String(message || 'Step 10 zoom render failed.').trim() || 'Step 10 zoom render failed.';
    const full = includePipelineVersion ? `[${CAPTION_RENDER_PIPELINE_VERSION}] ${base}` : base;
    return {
      success: false,
      error: full,
      errorCopied: copyTextToClipboardSafe(full)
    };
  };

  const parseFileUrlPath = (value = '') => {
    const raw = String(value || '').trim();
    if (!raw) return '';
    if (!/^file:\/\//i.test(raw)) return raw;
    try {
      return decodeURIComponent(new URL(raw).pathname || '');
    } catch (_err) {
      return raw;
    }
  };

  const videoPath = parseFileUrlPath(payload.videoPath || '');
  if (!videoPath) return failZoom('No Step 9 input video provided.');
  if (!fs.existsSync(videoPath)) return failZoom('Step 9 input video was not found on disk.');

  const settings = payload.settings && typeof payload.settings === 'object' ? payload.settings : {};
  const enabled = settings.enabled !== false;
  const durationSecRaw = Number(settings.durationSec || 1.2);
  const startScaleRaw = Number(settings.startScale || 1.0);
  const endScaleRaw = Number(settings.endScale || 1.14);
  const easingRaw = String(settings.easing || 'easeOut').trim().toLowerCase();
  const easing = easingRaw === 'linear' ? 'linear' : 'easeOut';

  const durationSec = Math.max(0.3, Math.min(4.0, Number.isFinite(durationSecRaw) ? durationSecRaw : 1.2));
  const startScale = Math.max(1.0, Math.min(1.6, Number.isFinite(startScaleRaw) ? startScaleRaw : 1.0));
  const endScale = Math.max(1.0, Math.min(1.6, Number.isFinite(endScaleRaw) ? endScaleRaw : 1.14));
  const outputNameRaw = String(payload.outputName || '').trim();
  const progressRunId = String(payload.progressRunId || '').trim();

  const sendZoomProgress = (percent = 0, message = '') => {
    if (!progressRunId) return;
    const webContents = _event?.sender;
    if (!webContents || webContents.isDestroyed()) return;
    try {
      webContents.send('tiktok-zoom-render-progress', {
        runId: progressRunId,
        percent: Math.max(0, Math.min(100, Number(percent) || 0)),
        message: String(message || '')
      });
    } catch (_err) {}
  };

  const probeDurationSec = (targetPath = '') =>
    new Promise((resolve) => {
      if (!targetPath || !fs.existsSync(targetPath)) {
        resolve(0);
        return;
      }
      let out = '';
      const proc = spawn(
        'ffprobe',
        ['-v', 'error', '-show_entries', 'format=duration', '-of', 'default=noprint_wrappers=1:nokey=1', targetPath],
        { stdio: ['ignore', 'pipe', 'ignore'] }
      );
      proc.stdout.on('data', (chunk) => {
        out += String(chunk || '');
      });
      proc.on('error', () => resolve(0));
      proc.on('close', () => {
        const value = Number(String(out || '').trim().split('\n').pop() || 0);
        resolve(Number.isFinite(value) && value > 0 ? value : 0);
      });
    });
  const probeResolution = (targetPath = '') =>
    new Promise((resolve) => {
      if (!targetPath || !fs.existsSync(targetPath)) {
        resolve({ width: 0, height: 0 });
        return;
      }
      let out = '';
      const proc = spawn(
        'ffprobe',
        [
          '-v',
          'error',
          '-select_streams',
          'v:0',
          '-show_entries',
          'stream=width,height',
          '-of',
          'csv=p=0:s=x',
          targetPath
        ],
        { stdio: ['ignore', 'pipe', 'ignore'] }
      );
      proc.stdout.on('data', (chunk) => {
        out += String(chunk || '');
      });
      proc.on('error', () => resolve({ width: 0, height: 0 }));
      proc.on('close', () => {
        const raw = String(out || '').trim().split('\n').pop() || '';
        const [wRaw, hRaw] = raw.split('x');
        const width = Number(wRaw || 0);
        const height = Number(hRaw || 0);
        resolve({
          width: Number.isFinite(width) && width > 0 ? Math.round(width) : 0,
          height: Number.isFinite(height) && height > 0 ? Math.round(height) : 0
        });
      });
    });

  const inputDuration = await probeDurationSec(videoPath);
  const inputRes = await probeResolution(videoPath);
  const outW = Math.max(320, Number(inputRes.width || 0) || 1080);
  const outH = Math.max(320, Number(inputRes.height || 0) || 1920);
  const zoomDuration = inputDuration > 0 ? Math.min(durationSec, inputDuration) : durationSec;
  const safeDurationForExpr = Math.max(0.3, zoomDuration);

  const outputDir = path.dirname(videoPath);
  const outputName =
    outputNameRaw.replace(/[^\w.-]+/g, '-').replace(/\.mp4$/i, '') || `tiktok-step10-zoom-${Date.now()}`;
  const outputPath = path.join(outputDir, `${outputName}.mp4`);

  const buildEncoderArgs = (encoder = '') => {
    if (encoder === 'libopenh264') return ['-c:v', 'libopenh264', '-b:v', '8M'];
    if (encoder === 'mpeg4') return ['-c:v', 'mpeg4', '-q:v', '2'];
    return ['-c:v', 'libx264', '-crf', '20'];
  };

  const runFfmpeg = (args) =>
    new Promise((resolve, reject) => {
      const proc = spawn('ffmpeg', sanitizeFfmpegArgs(args), { stdio: ['ignore', 'pipe', 'pipe'] });
      let err = '';
      let maxSentPercent = 0;
      proc.stderr.on('data', (data) => {
        const text = String(data || '');
        err += text;
        if (inputDuration > 0) {
          const lines = text.split(/[\r\n]+/);
          lines.forEach((line) => {
            const match = String(line).match(/time=(\d+):(\d+):(\d+(?:\.\d+)?)/);
            if (!match) return;
            const h = Number(match[1] || 0);
            const m = Number(match[2] || 0);
            const s = Number(match[3] || 0);
            if (![h, m, s].every(Number.isFinite)) return;
            const timeSec = h * 3600 + m * 60 + s;
            const percent = Math.max(0, Math.min(99, Math.round((timeSec / inputDuration) * 100)));
            if (percent > maxSentPercent) {
              maxSentPercent = percent;
              sendZoomProgress(percent, 'Rendering intro zoom');
            }
          });
        }
      });
      proc.on('error', (error) => reject(error));
      proc.on('close', (code) => {
        if (code === 0) {
          sendZoomProgress(100, 'Completed');
          resolve();
        } else {
          reject(new Error(err || `ffmpeg exited with ${code}`));
        }
      });
    });

  try {
    sendZoomProgress(2, 'Preparing zoom pipeline');
    const linearProgressExpr = `if(lte(in_time\\,${safeDurationForExpr.toFixed(3)})\\,in_time/${safeDurationForExpr.toFixed(3)}\\,1)`;
    const easedProgressExpr = easing === 'linear' ? linearProgressExpr : `1-pow(1-${linearProgressExpr}\\,2)`;
    const zoomExpr = `${startScale.toFixed(4)}+(${(endScale - startScale).toFixed(4)})*(${easedProgressExpr})`;
    // Use zoompan to guarantee frame-by-frame center-anchored zoom on constrained ffmpeg builds.
    const vf = enabled
      ? `setpts=PTS-STARTPTS,fps=30,zoompan=z='${zoomExpr}':x='iw/2-(iw/zoom/2)':y='ih/2-(ih/zoom/2)':d=1:s=${outW}x${outH}:fps=30,setsar=1`
      : 'null';

    const encoders = ['libopenh264', 'libx264', 'mpeg4'];
    const tryEncoders = async ({ audioMode = 'copy' } = {}) => {
      let lastErr = null;
      for (const enc of encoders) {
        try {
          const args = ['-i', videoPath, '-vf', vf, ...buildEncoderArgs(enc), '-pix_fmt', 'yuv420p'];
          if (audioMode === 'copy') args.push('-c:a', 'copy');
          else args.push('-c:a', 'aac', '-b:a', '192k');
          args.push('-movflags', '+faststart', '-y', outputPath);
          sendZoomProgress(5, `Encoding with ${enc}`);
          await runFfmpeg(args);
          return;
        } catch (err) {
          lastErr = err;
        }
      }
      throw lastErr || new Error('No compatible encoder available for Step 10 zoom render.');
    };

    try {
      await tryEncoders({ audioMode: 'copy' });
    } catch (_err) {
      await tryEncoders({ audioMode: 'aac' });
    }
    return {
      success: true,
      path: outputPath,
      pipelineVersion: CAPTION_RENDER_PIPELINE_VERSION
    };
  } catch (err) {
    return failZoom(err?.message || 'Step 10 zoom render failed.', { includePipelineVersion: true });
  }
});

ipcMain.handle('render-tiktok-sfx-video', async (_event, payload = {}) => {
  const failSfx = (message, { includePipelineVersion = false } = {}) => {
    const base = String(message || 'Step 11 SFX render failed.').trim() || 'Step 11 SFX render failed.';
    const full = includePipelineVersion ? `[${CAPTION_RENDER_PIPELINE_VERSION}] ${base}` : base;
    return {
      success: false,
      error: full,
      errorCopied: copyTextToClipboardSafe(full)
    };
  };

  const parseFileUrlPath = (value = '') => {
    const raw = String(value || '').trim();
    if (!raw) return '';
    if (!/^file:\/\//i.test(raw)) return raw;
    try {
      return decodeURIComponent(new URL(raw).pathname || '');
    } catch (_err) {
      return raw;
    }
  };
  const clampNumeric = (value, min, max, fallback) => {
    const n = Number(value);
    if (!Number.isFinite(n)) return fallback;
    return Math.max(min, Math.min(max, n));
  };

  const videoPath = parseFileUrlPath(payload.videoPath || '');
  if (!videoPath) return failSfx('No Step 11 input video provided.');
  if (!fs.existsSync(videoPath)) return failSfx('Step 11 input video was not found on disk.');
  const eventsRaw = Array.isArray(payload.events) ? payload.events : [];
  const events = eventsRaw
    .map((event, idx) => {
      const timeSec = Math.max(0, Number(event?.timeSec ?? event?.time ?? 0));
      const typeRaw = String(event?.type || '').trim().toLowerCase();
      const type = typeRaw === 'hit' || typeRaw === 'whoosh' ? typeRaw : 'pop';
      const gain = clampNumeric(event?.gain, 0.05, 1.5, 1);
      const query = String(event?.query || '').trim();
      const label = String(event?.label || '').trim();
      const sourceRaw = String(event?.source || '').trim().toLowerCase();
      const source = sourceRaw === 'local' || sourceRaw === 'dynamic' ? sourceRaw : 'auto';
      const localPathHint = parseFileUrlPath(event?.localPathHint || '') || String(event?.localPathHint || '').trim();
      const localNameHint = String(event?.localNameHint || '').trim();
      return {
        id: String(event?.id || `sfx-${idx + 1}`),
        timeSec,
        type,
        gain,
        query,
        label,
        source,
        localPathHint,
        localNameHint
      };
    })
    .filter((event) => Number.isFinite(event.timeSec))
    .sort((a, b) => a.timeSec - b.timeSec);
  if (!events.length) return failSfx('No Step 11 SFX events were provided.');

  const styleRaw = String(payload.style || 'engaging').trim().toLowerCase();
  const style = styleRaw === 'clean' || styleRaw === 'hype' ? styleRaw : 'engaging';
  const intensity = clampNumeric(payload.intensity, 0, 100, 60);
  const volume = clampNumeric(payload.volume, 0, 5000, 100);
  const outputNameRaw = String(payload.outputName || '').trim();
  const progressRunId = String(payload.progressRunId || '').trim();

  const progressWebContents = _event?.sender;
  const progressFrame = _event?.senderFrame;
  let progressChannelClosed = false;
  const closeProgressChannel = () => {
    progressChannelClosed = true;
  };
  if (progressWebContents && typeof progressWebContents.once === 'function') {
    progressWebContents.once('destroyed', closeProgressChannel);
    progressWebContents.once('render-process-gone', closeProgressChannel);
  }

  let lastSfxPercent = 0;
  const sendSfxProgress = (percent = null, message = '', trace = null) => {
    if (!progressRunId || progressChannelClosed) return;
    const webContents = progressWebContents;
    if (!webContents || webContents.isDestroyed()) {
      progressChannelClosed = true;
      return;
    }
    if (typeof webContents.isCrashed === 'function' && webContents.isCrashed()) {
      progressChannelClosed = true;
      return;
    }
    if (progressFrame && typeof progressFrame.isDestroyed === 'function' && progressFrame.isDestroyed()) {
      progressChannelClosed = true;
      return;
    }
    try {
      if (Number.isFinite(Number(percent))) {
        lastSfxPercent = Math.max(0, Math.min(100, Number(percent)));
      }
      const payload = {
        runId: progressRunId,
        percent: lastSfxPercent,
        message: String(message || '')
      };
      if (trace && typeof trace === 'object') payload.trace = trace;
      webContents.send('tiktok-sfx-render-progress', {
        ...payload
      });
    } catch (err) {
      if (/render frame was disposed/i.test(String(err?.message || ''))) {
        progressChannelClosed = true;
      }
    }
  };

  const probeDurationSec = (targetPath = '') =>
    new Promise((resolve) => {
      if (!targetPath || !fs.existsSync(targetPath)) {
        resolve(0);
        return;
      }
      let out = '';
      const proc = spawn(
        'ffprobe',
        ['-v', 'error', '-show_entries', 'format=duration', '-of', 'default=noprint_wrappers=1:nokey=1', targetPath],
        { stdio: ['ignore', 'pipe', 'ignore'] }
      );
      proc.stdout.on('data', (chunk) => {
        out += String(chunk || '');
      });
      proc.on('error', () => resolve(0));
      proc.on('close', () => {
        const value = Number(String(out || '').trim().split('\n').pop() || 0);
        resolve(Number.isFinite(value) && value > 0 ? value : 0);
      });
    });

  const probeHasAudio = (targetPath = '') =>
    new Promise((resolve) => {
      if (!targetPath || !fs.existsSync(targetPath)) {
        resolve(false);
        return;
      }
      const proc = spawn(
        'ffprobe',
        ['-v', 'error', '-select_streams', 'a:0', '-show_entries', 'stream=index', '-of', 'csv=p=0', targetPath],
        { stdio: ['ignore', 'pipe', 'ignore'] }
      );
      let out = '';
      proc.stdout.on('data', (chunk) => {
        out += String(chunk || '');
      });
      proc.on('error', () => resolve(false));
      proc.on('close', () => resolve(!!String(out || '').trim()));
    });
  const probeIntegratedLufs = (targetPath = '') =>
    new Promise((resolve) => {
      if (!targetPath || !fs.existsSync(targetPath)) {
        resolve(null);
        return;
      }
      let err = '';
      const proc = spawn(
        'ffmpeg',
        [
          '-hide_banner',
          '-nostats',
          '-i',
          targetPath,
          '-vn',
          '-af',
          'loudnorm=I=-16:TP=-1.5:LRA=11:print_format=json',
          '-f',
          'null',
          '-'
        ],
        { stdio: ['ignore', 'ignore', 'pipe'] }
      );
      proc.stderr.on('data', (chunk) => {
        err += String(chunk || '');
      });
      proc.on('error', () => resolve(null));
      proc.on('close', () => {
        const match = String(err || '').match(/\{\s*"input_i"[\s\S]*?\}/);
        if (!match) {
          resolve(null);
          return;
        }
        try {
          const parsed = JSON.parse(match[0]);
          const value = Number(parsed?.input_i);
          resolve(Number.isFinite(value) ? value : null);
        } catch (_err) {
          resolve(null);
        }
      });
    });

  const inputDuration = await probeDurationSec(videoPath);
  const hasAudio = await probeHasAudio(videoPath);
  const baseInputLufs = hasAudio ? await probeIntegratedLufs(videoPath) : null;
  const outputDir = path.dirname(videoPath);
  const outputName =
    outputNameRaw.replace(/[^\w.-]+/g, '-').replace(/\.mp4$/i, '') || `tiktok-step11-sfx-${Date.now()}`;
  const outputPath = path.join(outputDir, `${outputName}.mp4`);
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'tiktok-sfx-'));
  const freesoundToken = String(payload.freesoundToken || payload.freesoundApiKey || '').trim();
  const localLibrary = (Array.isArray(payload.localLibrary) ? payload.localLibrary : [])
    .map((item, idx) => {
      const localPath = parseFileUrlPath(item?.path || '');
      if (!localPath) return null;
      const name = String(item?.name || path.basename(localPath)).trim() || `local-${idx + 1}`;
      const keywords = Array.isArray(item?.keywords)
        ? item.keywords.map((k) => String(k || '').trim().toLowerCase()).filter(Boolean)
        : String(item?.keywords || '')
            .toLowerCase()
            .split(/\s|,/)
            .map((k) => k.trim())
            .filter(Boolean);
      return {
        id: String(item?.id || `local-${idx + 1}`),
        path: localPath,
        name,
        keywords: Array.from(new Set(keywords)).slice(0, 16)
      };
    })
    .filter((item) => item && item.path && fs.existsSync(item.path));

  const styleScale = style === 'clean' ? 0.82 : style === 'hype' ? 1.15 : 1;
  const intensityScale = 0.55 + intensity / 100;
  const volumeScale = Math.max(0, volume / 100);
  const normalizeSearchQuery = (value = '') =>
    String(value || '')
      .trim()
      .toLowerCase()
      .replace(/\s+/g, ' ')
      .slice(0, 120);
  const tokenizeSimple = (value = '') =>
    normalizeSearchQuery(value)
      .replace(/[^a-z0-9+\-\s]/g, ' ')
      .split(' ')
      .map((w) => w.trim())
      .filter(Boolean);
  const GENERIC_QUERY_WORDS = new Set([
    'sound',
    'sounds',
    'sfx',
    'effect',
    'effects',
    'audio',
    'noise',
    'content',
    'excitement'
  ]);
  const MOOD_QUERY_WORDS = new Set([
    'curious',
    'mysterious',
    'playful',
    'dramatic',
    'emotional',
    'uplifting',
    'tense',
    'suspenseful',
    'warm',
    'sad',
    'happy',
    'calm'
  ]);
  const SOURCE_HINT_WORDS = new Set([
    'music',
    'ambience',
    'ambient',
    'meow',
    'purr',
    'purring',
    'trill',
    'chirp',
    'hiss',
    'voice',
    'vocal',
    'whoosh',
    'swoosh',
    'pop',
    'click',
    'ding',
    'chime',
    'buzzer',
    'heartbeat'
  ]);
  const TONE_EXEMPT_WORDS = new Set([
    'notification',
    'ringtone',
    'phone',
    'sms',
    'text',
    'alarm',
    'ui',
    'interface',
    'button',
    'click',
    'beep',
    'ding',
    'chime'
  ]);
  const buildQueryCandidates = (event = {}) => {
    const rawQuery = normalizeSearchQuery(event?.query || '');
    const rawLabel = normalizeSearchQuery(event?.label || '');
    const rawReason = normalizeSearchQuery(event?.reason || '');
    const reduceGenericTerms = (value = '') => {
      const words = String(value || '')
        .split(' ')
        .map((w) => w.trim())
        .filter(Boolean);
      const reduced = words.filter((word) => !GENERIC_QUERY_WORDS.has(word));
      return normalizeSearchQuery(reduced.join(' '));
    };
    const normalizeIntentTokens = (value = '') => {
      let tokens = tokenizeSimple(reduceGenericTerms(value));
      if (!tokens.length) return [];
      const contextTokens = tokenizeSimple(`${rawQuery} ${rawLabel} ${rawReason} ${tokens.join(' ')}`);
      if (tokens.includes('tone')) {
        const keepTone = contextTokens.some((tok) => TONE_EXEMPT_WORDS.has(tok));
        if (!keepTone) tokens = tokens.map((tok) => (tok === 'tone' ? 'music' : tok));
      }
      const hasMood = tokens.some((tok) => MOOD_QUERY_WORDS.has(tok));
      const hasSource = tokens.some((tok) => SOURCE_HINT_WORDS.has(tok));
      if (hasMood && !hasSource) tokens.push('music');
      if (tokens.includes('cat') && tokens.includes('greeting') && !tokens.some((tok) => ['meow', 'purr', 'purring', 'trill', 'chirp', 'hiss'].includes(tok))) {
        tokens.push('meow');
      }
      tokens = Array.from(new Set(tokens.filter((tok) => !GENERIC_QUERY_WORDS.has(tok))));
      return tokens.slice(0, 4);
    };
    const out = [];
    const pushQuery = (tokens = []) => {
      const clean = normalizeSearchQuery((Array.isArray(tokens) ? tokens : []).join(' '));
      if (!clean || out.includes(clean)) return;
      out.push(clean);
    };
    const sourceValues = [rawQuery, rawLabel, rawReason].filter(Boolean);
    sourceValues.forEach((value) => {
      const tokens = normalizeIntentTokens(value);
      if (!tokens.length) return;
      pushQuery(tokens);
      const hasMood = tokens.some((tok) => MOOD_QUERY_WORDS.has(tok));
      const hasSource = tokens.some((tok) => SOURCE_HINT_WORDS.has(tok));
      if (hasMood && !hasSource) {
        const baseMood = tokens.filter((tok) => tok !== 'music' && tok !== 'ambience' && tok !== 'ambient').slice(0, 3);
        pushQuery([...baseMood, 'music']);
        pushQuery([...baseMood, 'ambience']);
      }
      if (tokens.includes('cat') && tokens.includes('greeting')) {
        pushQuery(['cat', 'greeting', 'meow']);
      }
    });
    return out.slice(0, 8);
  };
  const shuffleIndices = (len = 0) => {
    const arr = Array.from({ length: Math.max(0, Number(len) || 0) }, (_v, i) => i);
    for (let i = arr.length - 1; i > 0; i -= 1) {
      const j = Math.floor(Math.random() * (i + 1));
      const tmp = arr[i];
      arr[i] = arr[j];
      arr[j] = tmp;
    }
    return arr;
  };
  const SFX_LOCAL_CATEGORY_MATCHERS = {
    swoosh: ['swoosh', 'whoosh', 'swish', 'swipe', 'riser', 'transition'],
    pop: ['pop', 'plop', 'bubble', 'scenepop'],
    click: ['click', 'mouse', 'tap', 'tick', 'type', 'typing', 'scroll', 'shutter', 'camera'],
    right: ['right', 'correct', 'success', 'win', 'ding'],
    wrong: ['wrong', 'incorrect', 'fail', 'error', 'buzzer', 'boo'],
    magic: ['magic', 'reveal', 'sparkle', 'wizard', 'poof']
  };
  const getCategoryFromEvent = (event = {}) => {
    const signal = `${String(event?.query || '')} ${String(event?.label || '')}`.toLowerCase();
    if (!signal) return '';
    const hit = Object.entries(SFX_LOCAL_CATEGORY_MATCHERS).find(([, patterns]) =>
      patterns.some((pattern) => signal.includes(pattern))
    );
    return hit ? hit[0] : '';
  };
  const buildLocalCategoryPools = (library = []) => {
    const pools = {
      swoosh: [],
      pop: [],
      click: [],
      right: [],
      wrong: [],
      magic: []
    };
    (Array.isArray(library) ? library : []).forEach((item) => {
      const haystack = `${String(item?.name || '')} ${
        Array.isArray(item?.keywords) ? item.keywords.join(' ') : String(item?.keywords || '')
      }`
        .toLowerCase()
        .trim();
      if (!haystack) return;
      Object.entries(SFX_LOCAL_CATEGORY_MATCHERS).forEach(([category, patterns]) => {
        if (patterns.some((pattern) => haystack.includes(pattern))) pools[category].push(item);
      });
    });
    return pools;
  };
  const localCategoryPools = buildLocalCategoryPools(localLibrary);
  const localCategoryBags = {};
  let localLastPickedPath = '';
  const pickFromPool = (pool = [], key = '') => {
    if (!Array.isArray(pool) || !pool.length) return null;
    const bag = localCategoryBags[key];
    const hasValidBag = Array.isArray(bag) && bag.every((idx) => Number.isInteger(idx) && idx >= 0 && idx < pool.length);
    if (!hasValidBag) {
      localCategoryBags[key] = shuffleIndices(pool.length);
    }
    if (!localCategoryBags[key].length) {
      localCategoryBags[key] = shuffleIndices(pool.length);
    }
    const idx = Number(localCategoryBags[key].pop());
    if (!Number.isFinite(idx) || idx < 0 || idx >= pool.length) return pool[0] || null;
    return pool[idx] || null;
  };
  const resolveLocalSampleForEvent = (event = {}) => {
    if (!localLibrary.length) return '';
    const directPath = parseFileUrlPath(event?.localPathHint || '') || String(event?.localPathHint || '').trim();
    if (directPath && fs.existsSync(directPath)) return directPath;
    const nameHint = String(event?.localNameHint || '').trim().toLowerCase();
    if (nameHint) {
      const exactByName = localLibrary.find((item) => String(item?.name || '').trim().toLowerCase() === nameHint);
      if (exactByName?.path && fs.existsSync(exactByName.path)) return exactByName.path;
    }
    const category = getCategoryFromEvent(event);
    if (category && Array.isArray(localCategoryPools[category]) && localCategoryPools[category].length) {
      const first = pickFromPool(localCategoryPools[category], category);
      if (first?.path && fs.existsSync(first.path)) {
        if (first.path === localLastPickedPath && localCategoryPools[category].length > 1) {
          const second = pickFromPool(localCategoryPools[category], category);
          if (second?.path && fs.existsSync(second.path)) {
            localLastPickedPath = second.path;
            return second.path;
          }
        }
        localLastPickedPath = first.path;
        return first.path;
      }
    }
    // If a category is detected but no category pool is available, continue to
    // broader local matching instead of dropping the cue entirely.
    const candidates = buildQueryCandidates(event);
    const queryTokens = Array.from(new Set(candidates.flatMap((q) => tokenizeSimple(q))));
    if (!queryTokens.length) return '';
    const scored = [];
    localLibrary.forEach((item) => {
      const nameTokens = tokenizeSimple(item.name || '');
      const keywordTokens = Array.isArray(item.keywords) ? item.keywords : [];
      const tokenSet = new Set([...nameTokens, ...keywordTokens]);
      let score = 0;
      queryTokens.forEach((tok) => {
        if (tokenSet.has(tok)) score += 2;
        else if ([...tokenSet].some((cand) => cand.startsWith(tok) || tok.startsWith(cand))) score += 1;
      });
      if (!score) return;
      scored.push({ score, item });
    });
    if (!scored.length) return '';
    const maxScore = Math.max(...scored.map((entry) => Number(entry.score || 0)));
    const finalists = scored.filter((entry) => Number(entry.score || 0) >= maxScore);
    const diversified = finalists.filter((entry) => String(entry?.item?.path || '') !== String(localLastPickedPath || ''));
    const pool = diversified.length ? diversified : finalists;
    const picked = pool[Math.floor(Math.random() * pool.length)] || scored[0];
    if (picked?.item?.path) localLastPickedPath = String(picked.item.path);
    return picked?.item?.path && fs.existsSync(picked.item.path) ? picked.item.path : '';
  };
  const fetchFreesoundBank = async ({ token, query = '', max = 6, relaxed = false } = {}) => {
    if (!token || !query) return null;
    const endpoint = new URL('https://freesound.org/apiv2/search/text/');
    endpoint.searchParams.set('query', query);
    endpoint.searchParams.set('page_size', String(Math.max(4, Math.min(20, Number(max) || 8))));
    endpoint.searchParams.set(
      'fields',
      'id,name,license,duration,previews'
    );
    endpoint.searchParams.set(
      'filter',
      relaxed ? 'duration:[1 TO 3]' : 'license:"Creative Commons 0" duration:[1 TO 3]'
    );
    endpoint.searchParams.set('sort', 'score');
    const requestUrl = endpoint.toString();
    const res = await fetch(requestUrl, {
      headers: {
        Authorization: `Token ${token}`
      }
    });
    const json = await res.json().catch(() => ({}));
    if (!res.ok) {
      const msg = String(json?.detail || json?.error || json?.message || '').trim() || `HTTP ${res.status}`;
      throw new Error(`Freesound API error: ${msg}`);
    }
    const rows = (Array.isArray(json?.results) ? json.results : []).filter((row) => {
      const dur = Number(row?.duration || 0);
      return Number.isFinite(dur) && dur >= 1 && dur <= 3;
    });
    const previewUrls = rows
      .map((row) => {
        const preview =
          String(row?.previews?.['preview-hq-mp3'] || '').trim() ||
          String(row?.previews?.['preview-lq-mp3'] || '').trim();
        return preview;
      })
      .filter(Boolean)
      .slice(0, max);
    return {
      query,
      mode: relaxed ? 'relaxed' : 'strict',
      requestUrl,
      statusCode: Number(res.status || 0),
      resultCount: rows.length,
      previewUrls,
      responsePreview: rows.slice(0, 3).map((row) => ({
        id: Number(row?.id || 0),
        name: String(row?.name || '').trim(),
        duration: Number(row?.duration || 0),
        license: String(row?.license || '').trim()
      }))
    };
  };
  const cacheRemoteAudioFile = async (url, idx = 0, hint = 'sfx') => {
    const clean = String(url || '').trim();
    if (!clean) return { path: '', cacheHit: false };
    fs.mkdirSync(TIKTOK_SFX_PREVIEW_CACHE_DIR, { recursive: true });
    const extRaw = path.extname(clean.split('?')[0] || '').toLowerCase();
    const ext = extRaw === '.wav' || extRaw === '.ogg' || extRaw === '.mp3' ? extRaw : '.mp3';
    let hash = 2166136261;
    for (let i = 0; i < clean.length; i += 1) {
      hash ^= clean.charCodeAt(i);
      hash = Math.imul(hash, 16777619) >>> 0;
    }
    const stableName = `${hint}-${hash.toString(16)}${ext}`;
    const localPath = path.join(TIKTOK_SFX_PREVIEW_CACHE_DIR, stableName);
    if (fs.existsSync(localPath)) {
      try {
        const size = Number(fs.statSync(localPath).size || 0);
        if (size > 0) return { path: localPath, cacheHit: true };
      } catch (_err) {}
    }
    const res = await fetch(clean, { redirect: 'follow' });
    if (!res.ok) throw new Error(`Failed to download Freesound preview (${res.status})`);
    const arr = await res.arrayBuffer();
    fs.writeFileSync(localPath, Buffer.from(arr));
    return { path: localPath, cacheHit: false };
  };
  const previewCache = new Map();
  const queryResultCache = new Map();
  const resolveSampleForEvent = async (event = {}, idx = 0, { allowLocal = true } = {}) => {
    const sendTrace = (stage = 'searching', extra = {}) =>
      sendSfxProgress(null, 'Resolving query-matched clips', {
        eventIndex: idx,
        timeSec: Number(event?.timeSec || 0),
        label: String(event?.label || '').trim(),
        query: String(event?.query || '').trim(),
        status: stage,
        ...extra
      });
    sendSfxProgress(null, 'Resolving query-matched clips', {
      eventIndex: idx,
      timeSec: Number(event?.timeSec || 0),
      label: String(event?.label || '').trim(),
      status: 'searching'
    });
    if (allowLocal) {
      const localMatch = resolveLocalSampleForEvent(event, idx);
      if (localMatch) {
        sendTrace('selected-local', {
          selectedClip: path.basename(localMatch),
          outputPath: localMatch,
          source: 'local'
        });
        return { path: localMatch, source: 'local' };
      }
    }
    if (!freesoundToken) {
      sendTrace('failed', {
        source: 'dynamic',
        error: 'No local match and no Freesound token configured.'
      });
      return { path: '', source: '' };
    }
    const candidates = buildQueryCandidates(event);
    sendTrace('queued', {
      candidates,
      message: candidates.length
        ? `queued ${candidates.length} query candidate(s)`
        : 'no query candidate from AI event'
    });
    for (const query of candidates) {
      if (!query) continue;
      const modes = [{ id: 'strict', relaxed: false }, { id: 'relaxed', relaxed: true }];
      for (const mode of modes) {
        const cacheKey = `${mode.id}:${query}`;
        let bankData = queryResultCache.get(cacheKey);
        if (!bankData) {
          sendTrace('requesting', {
            query,
            mode: mode.id,
            message: 'GET /apiv2/search/text',
            requestUrl: `https://freesound.org/apiv2/search/text/?query=${encodeURIComponent(query)}`
          });
          try {
            bankData = await fetchFreesoundBank({ token: freesoundToken, query, max: 10, relaxed: mode.relaxed });
            queryResultCache.set(cacheKey, bankData);
          } catch (err) {
            sendTrace('failed', {
              query,
              mode: mode.id,
              error: String(err?.message || err || 'Unknown Freesound error').trim()
            });
            continue;
          }
        } else {
          sendTrace('cache-hit', {
            query,
            mode: mode.id,
            message: 'using cached search response'
          });
        }
        const previewUrls = Array.isArray(bankData?.previewUrls) ? bankData.previewUrls : [];
        sendTrace('response', {
          query,
          mode: mode.id,
          hits: previewUrls.length,
          requestUrl: String(bankData?.requestUrl || '').trim(),
          statusCode: Number(bankData?.statusCode || 0),
          resultCount: Number(bankData?.resultCount || 0),
          responsePreview: Array.isArray(bankData?.responsePreview) ? bankData.responsePreview : []
        });
        if (!previewUrls.length) continue;
        const selectedUrl = previewUrls[idx % previewUrls.length];
        if (!selectedUrl) continue;
        if (!previewCache.has(selectedUrl)) {
          sendTrace('downloading', {
            query,
            mode: mode.id,
            selectedUrl,
            message: 'downloading preview audio'
          });
          try {
            const local = await cacheRemoteAudioFile(selectedUrl, previewCache.size, 'query');
            const localPath = String(local?.path || '').trim();
            if (!localPath) throw new Error('No local cache path returned for Freesound preview');
            previewCache.set(selectedUrl, localPath);
            sendTrace(local?.cacheHit ? 'cache-hit' : 'downloaded', {
              query,
              mode: mode.id,
              selectedUrl,
              outputPath: localPath,
              selectedClip: path.basename(localPath),
              message: local?.cacheHit ? 'preview loaded from persistent cache' : 'preview downloaded and cached'
            });
          } catch (err) {
            sendTrace('failed', {
              query,
              mode: mode.id,
              selectedUrl,
              error: String(err?.message || err || 'Failed downloading preview clip').trim()
            });
            continue;
          }
        } else {
          sendTrace('cache-hit', {
            query,
            mode: mode.id,
            selectedUrl,
            selectedClip: path.basename(previewCache.get(selectedUrl) || '')
          });
        }
        const localPath = previewCache.get(selectedUrl);
        if (localPath && fs.existsSync(localPath)) {
          sendTrace('selected', {
            query,
            mode: mode.id,
            hits: previewUrls.length,
            selectedUrl,
            selectedClip: path.basename(localPath),
            outputPath: localPath,
            source: 'dynamic'
          });
          return { path: localPath, source: 'dynamic' };
        }
      }
    }
    sendTrace('failed', {
      error: 'No clip matched query candidates'
    });
    return { path: '', source: '' };
  };
  const describeCueShape = (event = {}) => {
    const signal = `${String(event?.query || '')} ${String(event?.label || '')}`.toLowerCase();
    if (/whoosh|swoosh|riser|transition|swipe/.test(signal)) return { dur: 1.35, vol: 0.16 };
    if (/hit|impact|thud|punch|slam|knock|clap/.test(signal)) return { dur: 1.1, vol: 0.2 };
    if (/meow|cat|vocal|voice|animal/.test(signal)) return { dur: 1.5, vol: 0.22 };
    return { dur: 1.2, vol: 0.16 };
  };

  const targetOutputLufs = -16;
  const loudnessDelta = Number.isFinite(baseInputLufs) ? baseInputLufs - targetOutputLufs : 0;
  const loudnessScale = clampNumeric(0.82 - clampNumeric(loudnessDelta / 12, -0.25, 0.25, 0) * 0.6, 0.62, 1.05, 0.82);
  const queuedEvents = events.slice(0, 180);
  const eventsPerSec = queuedEvents.length / Math.max(1, Number(inputDuration || queuedEvents[queuedEvents.length - 1]?.timeSec || 1));
  const densityScale = clampNumeric(1 - Math.max(0, eventsPerSec - 0.35) * 0.55, 0.6, 1, 1);
  const autoSfxGlobalScale = clampNumeric(loudnessScale * densityScale, 0.52, 1.05, 0.82);
  const mixSfxWeight = clampNumeric(0.72 * autoSfxGlobalScale, 0.4, 0.9, 0.65);

  sendSfxProgress(6, 'Resolving Freesound query clips and local fallbacks', {
    status: 'mix-profile',
    targetOutputLufs,
    baseInputLufs: Number.isFinite(baseInputLufs) ? Number(baseInputLufs) : null,
    eventsPerSec: Number.isFinite(eventsPerSec) ? Number(eventsPerSec.toFixed(3)) : 0,
    autoSfxGlobalScale: Number(autoSfxGlobalScale.toFixed(3)),
    mixSfxWeight: Number(mixSfxWeight.toFixed(3))
  });
  const eventDefs = [];
  let dynamicUsed = 0;
  let localFallbackCursor = 0;
  const maxDynamicAuto = Math.min(24, Math.max(6, Math.ceil(queuedEvents.length * 0.75)));
  const maxDynamicHard = Math.min(36, Math.max(maxDynamicAuto, Math.ceil(queuedEvents.length)));
  for (let idx = 0; idx < queuedEvents.length; idx += 1) {
    const event = queuedEvents[idx];
    const base = describeCueShape(event);
    const dur = clampNumeric(base.dur * styleScale, 1.0, 3.0, base.dur);
    const prevGap = idx > 0 ? Math.max(0, Number(event.timeSec || 0) - Number(queuedEvents[idx - 1]?.timeSec || 0)) : Number.MAX_SAFE_INTEGER;
    const nextGap =
      idx + 1 < queuedEvents.length
        ? Math.max(0, Number(queuedEvents[idx + 1]?.timeSec || 0) - Number(event.timeSec || 0))
        : Number.MAX_SAFE_INTEGER;
    const minGap = Math.min(prevGap, nextGap);
    const crowdScale = clampNumeric(minGap / 0.35, 0.55, 1.05, 1);
    const vol = clampNumeric(
      base.vol * intensityScale * volumeScale * clampNumeric(event.gain, 0.3, 1.6, 1) * autoSfxGlobalScale * crowdScale,
      0.0,
      12.0,
      base.vol
    );
    const timeSec = Math.max(0, Math.min(inputDuration > 0 ? Math.max(0, inputDuration - 0.05) : Number.MAX_SAFE_INTEGER, event.timeSec));
    const delayMs = Math.max(0, Math.round(timeSec * 1000));
    const fadeOutStart = Math.max(0.05, dur - 0.08);
    let samplePath = '';
    const sourcePref = String(event?.source || 'auto').trim().toLowerCase();
    const localOnlyRequested = sourcePref === 'local';
    const dynamicBudget = sourcePref === 'dynamic' ? maxDynamicHard : maxDynamicAuto;
    const dynamicFirstRequested = sourcePref === 'dynamic' || sourcePref === 'auto';
    let attemptedDynamic = false;
    if (dynamicFirstRequested && !localOnlyRequested && dynamicUsed < dynamicBudget) {
      attemptedDynamic = true;
      const resolved = await resolveSampleForEvent(event, idx, { allowLocal: false });
      samplePath = String(resolved?.path || '').trim();
      if (samplePath && String(resolved?.source || '') === 'dynamic') dynamicUsed += 1;
    }
    if (!samplePath && localOnlyRequested) {
      samplePath = resolveLocalSampleForEvent(event, idx);
    }
    if (!samplePath && localOnlyRequested) {
      sendSfxProgress(null, 'Resolving query-matched clips', {
        eventIndex: idx,
        timeSec: Number(event?.timeSec || 0),
        label: String(event?.label || '').trim(),
        query: String(event?.query || '').trim(),
        status: 'skipped',
        source: 'local',
        message: 'No local sound matched this cue.'
      });
    }
    if (!samplePath && !localOnlyRequested) {
      samplePath = resolveLocalSampleForEvent(event, idx);
    }
    const allowDynamic = !samplePath && !localOnlyRequested && !attemptedDynamic && dynamicUsed < dynamicBudget;
    if (allowDynamic) {
      const resolved = await resolveSampleForEvent(event, idx, { allowLocal: false });
      samplePath = String(resolved?.path || '').trim();
      if (samplePath && String(resolved?.source || '') === 'dynamic') dynamicUsed += 1;
    }
    if (!samplePath && !localOnlyRequested && !allowDynamic && (attemptedDynamic || dynamicUsed >= dynamicBudget)) {
      sendSfxProgress(null, 'Resolving query-matched clips', {
        eventIndex: idx,
        timeSec: Number(event?.timeSec || 0),
        label: String(event?.label || '').trim(),
        query: String(event?.query || '').trim(),
        status: 'skipped',
        source: 'dynamic',
        message: 'Dynamic query limit reached; using local fallback if available.'
      });
    }
    if (!samplePath && localLibrary.length) {
      const fallback = localLibrary[localFallbackCursor % localLibrary.length] || null;
      localFallbackCursor += 1;
      const fallbackPath = String(fallback?.path || '').trim();
      if (fallbackPath && fs.existsSync(fallbackPath)) {
        samplePath = fallbackPath;
        sendSfxProgress(null, 'Resolving query-matched clips', {
          eventIndex: idx,
          timeSec: Number(event?.timeSec || 0),
          label: String(event?.label || '').trim(),
          query: String(event?.query || '').trim(),
          status: 'selected-local',
          source: 'local',
          selectedClip: path.basename(fallbackPath),
          outputPath: fallbackPath,
          message: 'Fallback local clip used because no exact match was found.'
        });
      }
    }
    if (!samplePath) continue;
    eventDefs.push({ dur, vol, delayMs, fadeOutStart, samplePath });
  }
  if (!eventDefs.length) {
    return failSfx('No SFX clips were resolved. Add local sounds or provide dynamic cues with a Freesound token.');
  }

  const runFfmpeg = (args, { progressStart = 0, progressEnd = 100, progressMessage = 'Rendering SFX mix' } = {}) =>
    new Promise((resolve, reject) => {
      const proc = spawn('ffmpeg', sanitizeFfmpegArgs(args), { stdio: ['ignore', 'pipe', 'pipe'] });
      let err = '';
      let maxSentPercent = 0;
      proc.stderr.on('data', (data) => {
        const text = String(data || '');
        err += text;
        if (inputDuration > 0) {
          const lines = text.split(/[\r\n]+/);
          lines.forEach((line) => {
            const match = String(line).match(/time=(\d+):(\d+):(\d+(?:\.\d+)?)/);
            if (!match) return;
            const h = Number(match[1] || 0);
            const m = Number(match[2] || 0);
            const s = Number(match[3] || 0);
            if (![h, m, s].every(Number.isFinite)) return;
            const timeSec = h * 3600 + m * 60 + s;
            const innerPercent = Math.max(0, Math.min(100, Math.round((timeSec / inputDuration) * 100)));
            const mapped = Math.max(
              progressStart,
              Math.min(progressEnd - 1, Math.round(progressStart + ((progressEnd - progressStart) * innerPercent) / 100))
            );
            if (mapped > maxSentPercent) {
              maxSentPercent = mapped;
              sendSfxProgress(mapped, progressMessage);
            }
          });
        }
      });
      proc.on('error', (error) => reject(error));
      proc.on('close', (code) => {
        if (code === 0) {
          if (progressEnd >= 100) sendSfxProgress(100, 'Completed');
          else sendSfxProgress(progressEnd, progressMessage);
          resolve();
        } else {
          reject(new Error(err || `ffmpeg exited with ${code}`));
        }
      });
    });

  try {
    sendSfxProgress(2, 'Preparing event synthesis');
    const filterParts = [];
    const mixInputs = [];
    eventDefs.forEach((event, idx) => {
      const inputIndex = idx + 1;
      filterParts.push(
        `[${inputIndex}:a]aformat=sample_fmts=fltp:sample_rates=48000:channel_layouts=stereo,` +
          `atrim=0:${event.dur.toFixed(3)},asetpts=PTS-STARTPTS,` +
          `afade=t=in:st=0:d=0.01,afade=t=out:st=${event.fadeOutStart.toFixed(3)}:d=0.03,` +
          `volume=${event.vol.toFixed(4)},adelay=${event.delayMs}|${event.delayMs}[sfx${idx}]`
      );
      mixInputs.push(`[sfx${idx}]`);
    });
    filterParts.push(
      `${mixInputs.join('')}amix=inputs=${Math.max(1, mixInputs.length)}:normalize=0,` +
        `highpass=f=40,lowpass=f=12000,` +
        `dynaudnorm=f=120:g=13:m=8:s=5,` +
        `acompressor=threshold=-20dB:ratio=3.5:attack=5:release=70:makeup=3,` +
        `alimiter=limit=0.95[sfxmix]`
    );
    if (hasAudio) {
      filterParts.push(
        `[0:a]aformat=sample_fmts=fltp:sample_rates=48000:channel_layouts=stereo[base];` +
          `[base][sfxmix]amix=inputs=2:weights='1 ${mixSfxWeight.toFixed(3)}':normalize=0,alimiter=limit=0.97[aout]`
      );
    } else {
      filterParts.push('[sfxmix]alimiter=limit=0.97[aout]');
    }
    const filterComplex = filterParts.join(';');
    const filterPath = path.join(tmpRoot, `sfx-filter-${Date.now()}.txt`);
    fs.writeFileSync(filterPath, filterComplex, 'utf8');

    const mixedOutputPath = path.join(tmpRoot, `sfx-mixed-${Date.now()}.mp4`);
    const args = ['-i', videoPath];
    eventDefs.forEach((event) => {
      args.push('-i', event.samplePath);
    });
    args.push(
      '-filter_complex_script',
      filterPath,
      '-map',
      '0:v',
      '-map',
      '[aout]',
      '-c:v',
      'copy',
      '-c:a',
      'aac',
      '-b:a',
      '192k',
      '-movflags',
      '+faststart',
      '-y',
      mixedOutputPath
    );
    sendSfxProgress(8, 'Mixing base audio with SFX layer');
    await runFfmpeg(args, {
      progressStart: 8,
      progressEnd: 92,
      progressMessage: 'Rendering SFX mix'
    });
    sendSfxProgress(93, 'Normalizing final audio loudness');
    await runFfmpeg(
      [
        '-i',
        mixedOutputPath,
        '-map',
        '0:v:0',
        '-map',
        '0:a:0',
        '-c:v',
        'copy',
        '-af',
        `loudnorm=I=${targetOutputLufs}:TP=-1.5:LRA=11`,
        '-c:a',
        'aac',
        '-b:a',
        '192k',
        '-movflags',
        '+faststart',
        '-y',
        outputPath
      ],
      {
        progressStart: 93,
        progressEnd: 99,
        progressMessage: 'Normalizing final audio loudness'
      }
    );
    sendSfxProgress(100, 'Completed');
    return {
      success: true,
      path: outputPath,
      pipelineVersion: CAPTION_RENDER_PIPELINE_VERSION
    };
  } catch (err) {
    return failSfx(err?.message || 'Step 11 SFX render failed.', { includePipelineVersion: true });
  } finally {
    if (progressWebContents && typeof progressWebContents.removeListener === 'function') {
      progressWebContents.removeListener('destroyed', closeProgressChannel);
      progressWebContents.removeListener('render-process-gone', closeProgressChannel);
    }
    try {
      fs.rmSync(tmpRoot, { recursive: true, force: true });
    } catch (_err) {}
  }
});

ipcMain.handle('preview-tiktok-intro-mask', async (_event, payload = {}) => {
  const failPreview = (message, { includePipelineVersion = false } = {}) => {
    const base = String(message || 'Intro mask preview failed.').trim() || 'Intro mask preview failed.';
    const full = includePipelineVersion ? `[${CAPTION_RENDER_PIPELINE_VERSION}] ${base}` : base;
    return {
      success: false,
      error: full,
      errorCopied: copyTextToClipboardSafe(full)
    };
  };

  const parseFileUrlPath = (value = '') => {
    const raw = String(value || '').trim();
    if (!raw) return '';
    if (!/^file:\/\//i.test(raw)) return raw;
    try {
      return decodeURIComponent(new URL(raw).pathname || '');
    } catch (_err) {
      return raw;
    }
  };
  const clampNumeric = (value, min, max, fallback) => {
    const n = Number(value);
    if (!Number.isFinite(n)) return fallback;
    return Math.max(min, Math.min(max, n));
  };

  const avatarPathRaw = String(payload.avatarPath || payload.url || '').trim();
  const avatarPath = parseFileUrlPath(avatarPathRaw);
  if (!avatarPath) return failPreview('No intro avatar source path provided.');
  const isRemote = /^https?:\/\//i.test(avatarPath);
  if (!isRemote && !fs.existsSync(avatarPath)) return failPreview('Intro avatar source not found.');

  const width = Math.max(320, Math.round(Number(payload.width || 1080)));
  const height = Math.max(568, Math.round(Number(payload.height || 1920)));
  const startSec = Math.max(0, Number(payload.startSec || 0));
  const endSec = Math.max(startSec + 0.1, Number(payload.endSec || startSec + 2));
  const durationSec = Math.max(0.3, endSec - startSec);
  const modeRaw = String(payload.mode || 'greenscreen_black').toLowerCase();
  const mode = modeRaw === 'greenscreen' ? 'greenscreen' : 'greenscreen_black';
  const scale = clampNumeric(payload.scale, 0.18, 0.85, 0.52);
  const centerXPercent = clampNumeric(payload.centerXPercent, 0, 100, 50);
  const marginBottomPercent = clampNumeric(payload.marginBottomPercent, 0, 0.35, 0.03);
  const greenSimilarity = clampNumeric(payload.greenSimilarity, 0.05, 0.45, 0.24);
  const greenBlend = clampNumeric(payload.greenBlend, 0, 0.2, 0.06);
  const blackSimilarity = clampNumeric(payload.blackSimilarity, 0.005, 0.2, 0.04);
  const blackBlend = clampNumeric(payload.blackBlend, 0, 0.12, 0.01);
  const isImage = /\.(png|jpe?g|webp|bmp)$/i.test(String(avatarPath).split('?')[0] || '');
  const sourceType = String(payload.sourceType || '').trim().toLowerCase();
  const detectForeground = payload.detectForeground !== false && sourceType === 'scene_avatar_video' && !isImage;
  const previewStillOnly = payload.previewStillOnly !== false;
  let workingAvatarPath = avatarPath;
  let workingIsImage = isImage;
  let workingStartSec = startSec;
  let workingEndSec = endSec;
  let workingMaskPath = '';

  const downloadsDir = app.getPath('downloads');
  const outputNameRaw = String(payload.outputName || '').trim();
  const outputSafeBase =
    outputNameRaw.replace(/[^\w.-]+/g, '-').replace(/\.mp4$/i, '') || `tiktok-intro-mask-preview-${Date.now()}`;
  const outputPath = path.join(downloadsDir, `${outputSafeBase}.mp4`);
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'tiktok-intro-mask-'));
  let preparedColorPath = '';
  let preparedMaskPath = '';
  const progressRunId = String(payload.progressRunId || '').trim();
  const sendIntroMaskProgress = (percent = 0, message = '') => {
    if (!progressRunId) return;
    const wc = mainWindow?.webContents;
    if (!wc || wc.isDestroyed()) return;
    wc.send('tiktok-intro-mask-progress', {
      runId: progressRunId,
      percent: Math.max(0, Math.min(100, Number(percent) || 0)),
      message: String(message || '').trim()
    });
  };

  const runFfmpeg = (args) =>
    new Promise((resolve, reject) => {
      const ffmpegArgs = sanitizeFfmpegArgs(['-hide_banner', '-nostats', '-progress', 'pipe:2', ...args]);
      const proc = spawn('ffmpeg', ffmpegArgs, { stdio: ['ignore', 'pipe', 'pipe'] });
      let err = '';
      let maxSentPercent = 84;
      const startedAt = Date.now();
      const estMs = Math.max(2000, Math.min(18000, Math.round(durationSec * 1200)));
      const fallbackTimer = setInterval(() => {
        const elapsed = Date.now() - startedAt;
        const normalized = Math.max(0, Math.min(1, elapsed / estMs));
        const percent = Math.max(84, Math.min(96, Math.round(84 + normalized * 12)));
        if (percent <= maxSentPercent) return;
        maxSentPercent = percent;
        sendIntroMaskProgress(percent, 'Compositing mask frames');
      }, 350);
      proc.stderr.on('data', (data) => {
        const text = data.toString();
        err += text;
        const lines = text.split(/[\r\n]+/);
        lines.forEach((line) => {
          const clean = String(line || '').trim();
          if (!clean) return;
          if (!clean.startsWith('out_time_ms=') && !clean.startsWith('out_time_us=')) return;
          const raw = Number(clean.split('=')[1] || 0);
          if (!Number.isFinite(raw) || durationSec <= 0) return;
          const timeSec = clean.startsWith('out_time_us=') ? raw / 1000000 : raw / 1000000;
          const normalized = Math.max(0, Math.min(1, timeSec / durationSec));
          const percent = Math.max(84, Math.min(97, Math.round(84 + normalized * 13)));
          if (percent <= maxSentPercent) return;
          maxSentPercent = percent;
          sendIntroMaskProgress(percent, 'Compositing mask frames');
        });
      });
      proc.on('error', (error) => reject(error));
      proc.on('close', (code) => {
        clearInterval(fallbackTimer);
        if (code === 0) {
          sendIntroMaskProgress(99, 'Finalizing preview output');
          resolve();
        }
        else reject(new Error(err || `ffmpeg exited with ${code}`));
      });
    });
  const buildEncoderArgs = (encoder = '') => {
    if (encoder === 'libx264') {
      return ['-c:v', 'libx264', '-crf', '20'];
    }
    if (encoder === 'libopenh264') {
      return ['-c:v', 'libopenh264', '-b:v', '4M'];
    }
    if (encoder === 'mpeg4') {
      return ['-c:v', 'mpeg4', '-q:v', '4'];
    }
    return ['-c:v', 'libx264', '-crf', '20'];
  };
  const writeFilterScript = () => {
    if (detectForeground && workingMaskPath) {
      const scriptPath = path.join(tmpRoot, `filter-${Date.now()}-${Math.random().toString(36).slice(2)}.txt`);
      const chain =
        `[0:v]trim=start=${workingStartSec.toFixed(3)}:end=${workingEndSec.toFixed(3)},setpts=PTS-STARTPTS,format=rgba[color];` +
        `[1:v]trim=start=${workingStartSec.toFixed(3)}:end=${workingEndSec.toFixed(3)},setpts=PTS-STARTPTS,format=gray[mask];` +
        `[color][mask]alphamerge[avatar];` +
        `[avatar]null[vout]`;
      fs.writeFileSync(scriptPath, chain, 'utf8');
      return scriptPath;
    }
    const keyFilter =
      mode === 'greenscreen'
        ? `colorkey=0x00FF00:${Number(greenSimilarity || 0.24).toFixed(3)}:${Number(greenBlend || 0.06).toFixed(3)}`
        : `colorkey=0x00FF00:${Number(greenSimilarity || 0.24).toFixed(3)}:${Number(greenBlend || 0.06).toFixed(3)},` +
          `colorkey=0x000000:${Number(blackSimilarity || 0.04).toFixed(3)}:${Number(blackBlend || 0.01).toFixed(3)}`;
    const scriptPath = path.join(tmpRoot, `filter-${Date.now()}-${Math.random().toString(36).slice(2)}.txt`);
    const sourcePrep = workingIsImage
      ? `[0:v]format=rgba,${keyFilter}[avatar];`
      : `[0:v]trim=start=${workingStartSec.toFixed(3)}:end=${workingEndSec.toFixed(3)},setpts=PTS-STARTPTS,` +
        `format=rgba,${keyFilter}[avatar];`;
    const chain = sourcePrep + `[avatar]null[vout]`;
    fs.writeFileSync(scriptPath, chain, 'utf8');
    return scriptPath;
  };

  try {
    sendIntroMaskProgress(2, 'Preparing intro mask job');
    if (isRemote) {
      sendIntroMaskProgress(6, 'Caching remote Scene 1 source locally');
      const remoteExtMatch = String(avatarPath).match(/\.([a-z0-9]{2,6})(?:\?|$)/i);
      const remoteExt = remoteExtMatch ? `.${remoteExtMatch[1].toLowerCase()}` : '.mp4';
      const cachedPath = path.join(tmpRoot, `intro-remote-${Date.now()}${remoteExt}`);
      await downloadRemoteMediaToFile(avatarPath, cachedPath);
      workingAvatarPath = cachedPath;
      sendIntroMaskProgress(12, 'Remote source cached');
    }
    if (detectForeground) {
      sendIntroMaskProgress(14, 'Extracting avatar foreground');
      const extractedPath = path.join(tmpRoot, `intro-foreground-${Date.now()}.mp4`);
      const maskPath = path.join(tmpRoot, `intro-foreground-mask-${Date.now()}.mp4`);
      const extractionStartSec = previewStillOnly ? Math.min(endSec - 0.12, startSec + Math.min(0.35, durationSec * 0.28)) : startSec;
      const extractionEndSec = previewStillOnly
        ? Math.max(extractionStartSec + 0.12, Math.min(endSec, extractionStartSec + Math.min(0.85, durationSec)))
        : endSec;
      const extraction = await runAvatarForegroundExtraction({
        inputPath: workingAvatarPath,
        outputPath: extractedPath,
        maskOutputPath: maskPath,
        startSec: extractionStartSec,
        endSec: extractionEndSec,
        maxFrames: previewStillOnly ? 1 : 0,
        fastMode: previewStillOnly,
        onProgress: (pct, message = '') => {
          const hasPct = Number.isFinite(Number(pct));
          const mapped = hasPct ? Math.max(16, Math.min(74, Math.round(16 + (Number(pct || 0) / 100) * 58))) : 18;
          const suffix = String(message || '').trim();
          const label = suffix || (hasPct ? `Extracting avatar foreground (${Math.round(Number(pct || 0))}%)` : 'Extracting avatar foreground');
          sendIntroMaskProgress(mapped, label);
        }
      });
      workingAvatarPath = extraction.colorPath;
      workingMaskPath = extraction.maskPath || '';
      if (!workingMaskPath) {
        throw new Error('Foreground extraction did not produce a usable alpha mask.');
      }
      workingIsImage = false;
      workingStartSec = 0;
      workingEndSec = durationSec;
      sendIntroMaskProgress(76, 'Foreground extraction complete');
      const cacheDir = path.join(app.getPath('userData'), 'intro_mask_cache');
      fs.mkdirSync(cacheDir, { recursive: true });
      preparedColorPath = path.join(cacheDir, `intro-mask-color-${Date.now()}.mp4`);
      preparedMaskPath = path.join(cacheDir, `intro-mask-alpha-${Date.now()}.mp4`);
      fs.copyFileSync(workingAvatarPath, preparedColorPath);
      fs.copyFileSync(workingMaskPath, preparedMaskPath);
    }
    const encoders = ['libx264', 'libopenh264', 'mpeg4'];
    let lastErr = null;
      for (const encoder of encoders) {
      try {
        sendIntroMaskProgress(78, `Checking encoder (${encoder})`);
        const filterScript = writeFilterScript();
        sendIntroMaskProgress(82, 'Building mask filter graph');
        const args = [];
        if (workingIsImage) args.push('-loop', '1', '-t', durationSec.toFixed(3), '-i', workingAvatarPath);
        else args.push('-stream_loop', '-1', '-i', workingAvatarPath);
        if (detectForeground && workingMaskPath) {
          args.push('-stream_loop', '-1', '-i', workingMaskPath);
        }
        sendIntroMaskProgress(84, workingIsImage ? 'Rendering intro mask from image source' : 'Rendering intro mask from scene clip');
        args.push(
          '-filter_complex_script',
          filterScript,
          '-map',
          '[vout]',
          ...buildEncoderArgs(encoder),
          '-pix_fmt',
          'yuv420p',
          '-r',
          '30'
        );
        if (previewStillOnly) {
          args.push('-frames:v', '1');
        } else {
          args.push('-t', durationSec.toFixed(3));
        }
        args.push(
          '-movflags',
          '+faststart',
          '-y',
          outputPath
        );
        await runFfmpeg(args);
        sendIntroMaskProgress(100, 'Intro mask preview complete');
        return {
          success: true,
          path: outputPath,
          durationSec,
          preparedColorPath: preparedColorPath || '',
          preparedMaskPath: preparedMaskPath || '',
          pipelineVersion: CAPTION_RENDER_PIPELINE_VERSION
        };
      } catch (err) {
        lastErr = err;
      }
    }
    throw lastErr || new Error('No compatible encoder available for intro mask preview.');
  } catch (err) {
    sendIntroMaskProgress(0, 'Intro mask preview failed');
    return failPreview(err?.message || 'Intro mask preview failed.', {
      includePipelineVersion: true
    });
  } finally {
    try {
      fs.rmSync(tmpRoot, { recursive: true, force: true });
    } catch (_err) {}
  }
});

ipcMain.handle('publish-social-posts', async (_event, payload = {}) => {
  const videoPathRaw = String(payload.videoPath || '').trim();
  const caption = String(payload.caption || '').trim();
  const platforms = payload.platforms && typeof payload.platforms === 'object' ? payload.platforms : {};
  const creds = payload.credentials && typeof payload.credentials === 'object' ? payload.credentials : {};
  const kieApiKey = String(payload.kieApiKey || '').trim();

  if (!videoPathRaw) return { success: false, error: 'No video path provided.' };
  if (!caption) return { success: false, error: 'Caption is empty.' };

  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const readJson = async (res) => {
    const text = await res.text();
    try {
      return text ? JSON.parse(text) : {};
    } catch (_err) {
      return { raw: text || '' };
    }
  };
  const ensurePublicVideoUrl = async () => {
    if (/^https?:\/\//i.test(videoPathRaw)) return videoPathRaw;
    if (!fs.existsSync(videoPathRaw)) throw new Error('Video file not found.');
    if (!kieApiKey) {
      throw new Error('Kie.ai key required to host local video for social posting.');
    }
    const uploaded = await uploadFileStream(videoPathRaw, {
      apiKey: kieApiKey,
      uploadPath: 'video/social'
    });
    return uploaded.url;
  };

  let publicVideoUrl = '';
  try {
    publicVideoUrl = await ensurePublicVideoUrl();
  } catch (err) {
    return {
      success: false,
      error: err?.message || 'Could not prepare video for social posting.',
      hostedVideoUrl: '',
      results: []
    };
  }
  const results = [];

  const publishTikTok = async () => {
    const token = String(creds.tiktokToken || '').trim();
    if (!token) throw new Error('TikTok token missing.');
    const body = {
      post_info: {
        title: caption.slice(0, 2200),
        privacy_level: 'PUBLIC_TO_EVERYONE',
        disable_comment: false,
        disable_duet: false,
        disable_stitch: false
      },
      source_info: {
        source: 'PULL_FROM_URL',
        video_url: publicVideoUrl
      }
    };
    const res = await fetch('https://open.tiktokapis.com/v2/post/publish/video/init/', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${token}`,
        'Content-Type': 'application/json'
      },
      body: JSON.stringify(body)
    });
    const parsed = await readJson(res);
    if (!res.ok) {
      throw new Error(parsed?.error?.message || parsed?.message || `TikTok publish failed (${res.status})`);
    }
    return {
      postId: parsed?.data?.publish_id || parsed?.data?.task_id || '',
      raw: parsed
    };
  };

  const publishInstagram = async () => {
    const token = String(creds.instagramToken || '').trim();
    const userId = String(creds.instagramUserId || '').trim();
    if (!token || !userId) throw new Error('Instagram token/user ID missing.');
    const createParams = new URLSearchParams({
      media_type: 'REELS',
      video_url: publicVideoUrl,
      caption,
      access_token: token
    });
    const createRes = await fetch(`https://graph.facebook.com/v21.0/${encodeURIComponent(userId)}/media`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: createParams
    });
    const createJson = await readJson(createRes);
    if (!createRes.ok || !createJson?.id) {
      throw new Error(createJson?.error?.message || `Instagram media create failed (${createRes.status})`);
    }
    const creationId = String(createJson.id);

    let statusCode = 'IN_PROGRESS';
    for (let i = 0; i < 40; i += 1) {
      await sleep(3000);
      const statusRes = await fetch(
        `https://graph.facebook.com/v21.0/${encodeURIComponent(creationId)}?fields=status_code,status&access_token=${encodeURIComponent(token)}`
      );
      const statusJson = await readJson(statusRes);
      statusCode = String(statusJson?.status_code || statusJson?.status || '').toUpperCase();
      if (statusCode === 'FINISHED' || statusCode === 'PUBLISHED') break;
      if (statusCode === 'ERROR' || statusCode === 'FAILED') {
        throw new Error(statusJson?.error?.message || 'Instagram media processing failed.');
      }
    }

    const publishParams = new URLSearchParams({
      creation_id: creationId,
      access_token: token
    });
    const publishRes = await fetch(`https://graph.facebook.com/v21.0/${encodeURIComponent(userId)}/media_publish`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: publishParams
    });
    const publishJson = await readJson(publishRes);
    if (!publishRes.ok || !publishJson?.id) {
      throw new Error(publishJson?.error?.message || `Instagram publish failed (${publishRes.status})`);
    }
    return { postId: String(publishJson.id), raw: publishJson };
  };

  const publishFacebook = async () => {
    const token = String(creds.facebookToken || '').trim();
    const pageId = String(creds.facebookPageId || '').trim();
    if (!token || !pageId) throw new Error('Facebook token/page ID missing.');
    const params = new URLSearchParams({
      file_url: publicVideoUrl,
      description: caption,
      access_token: token
    });
    const res = await fetch(`https://graph.facebook.com/v21.0/${encodeURIComponent(pageId)}/videos`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: params
    });
    const parsed = await readJson(res);
    if (!res.ok || !parsed?.id) {
      throw new Error(parsed?.error?.message || `Facebook video publish failed (${res.status})`);
    }
    return { postId: String(parsed.id), raw: parsed };
  };

  const runPublish = async (platform, enabled, fn) => {
    if (!enabled) return;
    try {
      const info = await fn();
      results.push({
        platform,
        success: true,
        postId: info?.postId || '',
        detail: info?.raw || {}
      });
    } catch (err) {
      results.push({
        platform,
        success: false,
        error: err.message || 'Publish failed.'
      });
    }
  };

  try {
    await runPublish('tiktok', !!platforms.tiktok, publishTikTok);
    await runPublish('instagram', !!platforms.instagram, publishInstagram);
    await runPublish('facebook', !!platforms.facebook, publishFacebook);
    return {
      success: true,
      hostedVideoUrl: publicVideoUrl,
      results
    };
  } catch (err) {
    return {
      success: false,
      error: err.message || 'Publish workflow failed.',
      hostedVideoUrl: publicVideoUrl,
      results
    };
  }
});

ipcMain.handle('extract-video-frames', async (_event, payload = {}) => {
  const { url = '', timestamps = [] } = payload;
  if (!url) return { success: false, error: 'No video URL provided.' };
  const times = Array.isArray(timestamps) ? timestamps.filter((t) => Number.isFinite(t) && t >= 0) : [];
  if (!times.length) return { success: false, error: 'No timestamps provided.' };
  const tmpDir = path.join(os.tmpdir(), 'amelia_frames');
  fs.mkdirSync(tmpDir, { recursive: true });
  const results = [];
  try {
    for (let i = 0; i < times.length; i += 1) {
      const stamp = Date.now();
      const outPath = path.join(tmpDir, `frame-${stamp}-${i}.jpg`);
      await new Promise((resolve, reject) => {
        const args = [
          '-y',
          '-loglevel',
          'error',
          '-ss',
          String(times[i]),
          '-i',
          url,
          '-frames:v',
          '1',
          '-vf',
          'scale=512:-1',
          '-q:v',
          '2',
          outPath
        ];
        const proc = spawn('ffmpeg', sanitizeFfmpegArgs(args), { stdio: ['ignore', 'pipe', 'pipe'] });
        let err = '';
        proc.stderr.on('data', (data) => {
          err += data.toString();
        });
        proc.on('error', (error) => reject(error));
        proc.on('close', (code) => {
          if (code === 0) resolve();
          else reject(new Error(err || `ffmpeg exited with ${code}`));
        });
      });
      const buffer = fs.readFileSync(outPath);
      const dataUrl = `data:image/jpeg;base64,${buffer.toString('base64')}`;
      results.push(dataUrl);
      fs.unlinkSync(outPath);
    }
    return { success: true, frames: results };
  } catch (err) {
    return { success: false, error: err.message };
  }
});

ipcMain.handle('download-youtube-clip', async (_event, payload = {}) => {
  const { url = '', sceneId = '', runId = '' } = payload;
  const getExportCtx = () => {
    const key = String(runId || '').trim();
    if (!key) return null;
    return activeTikTokExports.get(key) || null;
  };
  const isCancelled = () => {
    const ctx = getExportCtx();
    return !!ctx?.cancelled;
  };
  const ensureNotCancelled = () => {
    if (isCancelled()) throw new Error('Export reset by user.');
  };
  if (!url) return { success: false, error: 'No YouTube URL provided.' };
  try {
    ensureNotCancelled();
    if (!ytdl.validateURL(url)) {
      return { success: false, error: 'Invalid YouTube URL.' };
    }
    fs.mkdirSync(YOUTUBE_CACHE_DIR, { recursive: true });
    const stamp = Date.now();
    const safeScene = String(sceneId || 'clip').replace(/[^\w.-]+/g, '_');
    const videoId = ytdl.getURLVideoID(url);
    const ipv4Agent = new Agent({ connect: { family: 4 } });
    const sendProgress = (percent, line) => {
      if (!mainWindow) return;
      mainWindow.webContents.send('youtube-download-progress', {
        sceneId,
        percent,
        line
      });
    };
    const MAX_ATTEMPTS = 3;
    const ATTEMPT_TIMEOUT_MS = 4 * 60 * 1000;
    const STALL_TIMEOUT_MS = 20000;
    const withTimeout = (promise, ms, label) =>
      Promise.race([
        promise,
        new Promise((_, reject) => {
          const t = setTimeout(() => {
            clearTimeout(t);
            reject(new Error(label || 'Timed out'));
          }, ms);
        })
      ]);
    const downloadFromUrl = async (downloadUrl, extHint = 'mp4') => {
      const outPath = path.join(YOUTUBE_CACHE_DIR, `${safeScene}-${stamp}.${extHint}`);
      const controller = new AbortController();
      const ctx = getExportCtx();
      if (ctx) ctx.fetchControllers.add(controller);
      let lastChunkAt = Date.now();
      const stallTimer = setInterval(() => {
        if (isCancelled()) {
          sendProgress(0, 'Export reset. Cancelling download…');
          controller.abort();
          return;
        }
        if (Date.now() - lastChunkAt > STALL_TIMEOUT_MS) {
          sendProgress(0, 'Download stalled. Aborting for retry…');
          controller.abort();
        }
      }, 5000);
      try {
        sendProgress(0, 'Connecting to video stream…');
        const res = await withTimeout(
          fetch(downloadUrl, { redirect: 'follow', signal: controller.signal, dispatcher: ipv4Agent }),
          30000,
          'Video download timed out.'
        );
        if (!res.ok || !res.body) {
          clearInterval(stallTimer);
          throw new Error(`Download failed (HTTP ${res.status}).`);
        }
        const total = Number(res.headers.get('content-length')) || 0;
        const file = fs.createWriteStream(outPath);
        let downloaded = 0;
        let lastReport = 0;
        for await (const chunk of res.body) {
          ensureNotCancelled();
          lastChunkAt = Date.now();
          downloaded += chunk.length;
          if (!file.write(chunk)) {
            await new Promise((resolve) => file.once('drain', resolve));
          }
          if (total) {
            const percent = (downloaded / total) * 100;
            sendProgress(percent, `Downloading… ${percent.toFixed(1)}%`);
          } else if (Date.now() - lastReport > 1000) {
            lastReport = Date.now();
            sendProgress(0, `Downloading… ${Math.round(downloaded / 1024 / 1024)}MB`);
          }
        }
        clearInterval(stallTimer);
        if (ctx) ctx.fetchControllers.delete(controller);
        await new Promise((resolve, reject) => {
          file.end(() => resolve());
          file.on('error', reject);
        });
        if (!fs.existsSync(outPath)) {
          throw new Error('Download did not produce a file.');
        }
        return outPath;
      } catch (err) {
        clearInterval(stallTimer);
        if (ctx) ctx.fetchControllers.delete(controller);
        if (fs.existsSync(outPath)) {
          fs.unlinkSync(outPath);
        }
        throw err;
      }
    };

    const tryYtdlCore = async (attemptLabel = '') => {
      sendProgress(0, `${attemptLabel}Fetching YouTube metadata…`);
      const requestOptions = {
        headers: {
          'User-Agent':
            'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36',
          'Accept-Language': 'en-US,en;q=0.9'
        },
        family: 4
      };
      const info = await withTimeout(
        ytdl.getInfo(url, {
          requestOptions
        }),
        30000,
        'YouTube metadata timed out.'
      );
      sendProgress(0, `${attemptLabel}Selecting YouTube format…`);
      let format = ytdl.chooseFormat(info.formats, { quality: 'highest', filter: 'audioandvideo' });
      if (!format || !format.url) {
        format = ytdl.chooseFormat(info.formats, { quality: 'highestvideo', filter: 'videoonly' });
      }
      if (!format || !format.url) {
        throw new Error('No downloadable YouTube format found.');
      }
      const container = format.container || (format.mimeType || '').split('/')[1]?.split(';')[0] || 'mp4';
      const outPath = path.join(YOUTUBE_CACHE_DIR, `${safeScene}-${stamp}.${container}`);
      sendProgress(0, `${attemptLabel}YouTube download started (${container}).`);
      try {
        await withTimeout(
          new Promise((resolve, reject) => {
            const stream = ytdl(url, {
              format,
              highWaterMark: 1 << 25,
              requestOptions
            });
            const file = fs.createWriteStream(outPath);
            let lastChunkAt = Date.now();
            const stallTimer = setInterval(() => {
              if (isCancelled()) {
                sendProgress(0, 'Export reset. Cancelling download…');
                stream.destroy(new Error('Export reset by user.'));
                return;
              }
              if (Date.now() - lastChunkAt > STALL_TIMEOUT_MS) {
                sendProgress(0, 'Download stalled. Aborting for retry…');
                stream.destroy(new Error('Download stalled.'));
              }
            }, 5000);
            stream.on('response', () => {
              sendProgress(0, 'Downloading stream connected…');
            });
            stream.on('info', (_info, currentFormat) => {
              const label = currentFormat?.qualityLabel || currentFormat?.itag || 'stream';
              sendProgress(0, `Downloading ${label}…`);
            });
            stream.on('progress', (_chunkLength, downloaded, total) => {
              lastChunkAt = Date.now();
              const percent = total ? (downloaded / total) * 100 : 0;
              sendProgress(percent, `Downloading… ${percent.toFixed(1)}%`);
            });
            stream.on('data', () => {
              lastChunkAt = Date.now();
            });
            stream.on('error', (error) => {
              clearInterval(stallTimer);
              reject(error);
            });
            file.on('finish', () => {
              clearInterval(stallTimer);
              resolve();
            });
            file.on('error', (error) => {
              clearInterval(stallTimer);
              reject(error);
            });
            stream.pipe(file);
          }),
          ATTEMPT_TIMEOUT_MS,
          'YouTube download timed out.'
        );
        if (!fs.existsSync(outPath)) {
          throw new Error('YouTube download did not produce a file.');
        }
        return outPath;
      } catch (err) {
        if (fs.existsSync(outPath)) {
          fs.unlinkSync(outPath);
        }
        throw err;
      }
    };

    const parseJsonOrThrow = async (res, sourceLabel = 'Fallback') => {
      const contentType = String(res.headers.get('content-type') || '').toLowerCase();
      const text = await res.text();
      if (!contentType.includes('application/json')) {
        const preview = text.slice(0, 80).replace(/\s+/g, ' ').trim();
        throw new Error(`${sourceLabel} returned non-JSON (${res.status})${preview ? `: ${preview}` : ''}`);
      }
      try {
        return JSON.parse(text);
      } catch (err) {
        const preview = text.slice(0, 80).replace(/\s+/g, ' ').trim();
        throw new Error(
          `${sourceLabel} JSON parse failed${preview ? `: ${preview}` : ''}${
            err?.message ? ` (${err.message})` : ''
          }`
        );
      }
    };

    const fallbackFetchOptions = {
      dispatcher: ipv4Agent,
      headers: {
        'User-Agent':
          'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36',
        Accept: 'application/json,text/plain,*/*',
        'Accept-Language': 'en-US,en;q=0.9'
      }
    };

    const tryInvidious = async () => {
      const instances = [
        'https://yewtu.be',
        'https://vid.puffyan.us',
        'https://invidious.fdn.fr',
        'https://invidious.privacyredirect.com'
      ];
      let lastErr = null;
      for (const base of instances) {
        try {
          sendProgress(0, `Fallback: checking ${base}…`);
          const apiUrl = `${base}/api/v1/videos/${videoId}`;
          const res = await withTimeout(
            fetch(apiUrl, fallbackFetchOptions),
            15000,
            'Invidious metadata timed out.'
          );
          if (!res.ok) throw new Error(`Invidious HTTP ${res.status}`);
          const data = await parseJsonOrThrow(res, `Invidious ${base}`);
          const formats = []
            .concat(data.formatStreams || [])
            .concat(data.adaptiveFormats || [])
            .filter((f) => f && f.url && String(f.type || '').includes('video/'));
          if (!formats.length) throw new Error('No formats from Invidious.');
          const mp4 = formats.filter((f) => String(f.type || '').includes('mp4'));
          const pickFrom = mp4.length ? mp4 : formats;
          pickFrom.sort(
            (a, b) =>
              Number(b.height || 0) - Number(a.height || 0) ||
              Number(b.bitrate || 0) - Number(a.bitrate || 0)
          );
          const picked = pickFrom[0];
          const extHint = String(picked.type || '').includes('webm') ? 'webm' : 'mp4';
          sendProgress(0, `Fallback download from ${base}…`);
          return await downloadFromUrl(picked.url, extHint);
        } catch (err) {
          lastErr = err;
          sendProgress(0, `Fallback failed at ${base}: ${err.message}`);
        }
      }
      throw lastErr || new Error('Invidious fallback failed.');
    };

    const tryPiped = async () => {
      const instances = [
        'https://piped.video',
        'https://pipedapi.kavin.rocks',
        'https://api.piped.video'
      ];
      let lastErr = null;
      for (const base of instances) {
        try {
          sendProgress(0, `Fallback: checking ${base}…`);
          const apiUrl = `${base}/api/v1/streams/${videoId}`;
          const res = await withTimeout(
            fetch(apiUrl, fallbackFetchOptions),
            15000,
            'Piped metadata timed out.'
          );
          if (!res.ok) throw new Error(`Piped HTTP ${res.status}`);
          const data = await parseJsonOrThrow(res, `Piped ${base}`);
          const formats = (data.videoStreams || []).filter((f) => f && f.url);
          if (!formats.length) throw new Error('No formats from Piped.');
          const mp4 = formats.filter((f) => String(f.format || f.mimeType || '').includes('mp4'));
          const pickFrom = mp4.length ? mp4 : formats;
          pickFrom.sort(
            (a, b) =>
              Number(b.height || 0) - Number(a.height || 0) ||
              Number(b.bitrate || 0) - Number(a.bitrate || 0)
          );
          const picked = pickFrom[0];
          const extHint = String(picked.format || picked.mimeType || '').includes('webm') ? 'webm' : 'mp4';
          sendProgress(0, `Fallback download from ${base}…`);
          return await downloadFromUrl(picked.url, extHint);
        } catch (err) {
          lastErr = err;
          sendProgress(0, `Fallback failed at ${base}: ${err.message}`);
        }
      }
      throw lastErr || new Error('Piped fallback failed.');
    };

    const tryYtDlp = async (attemptLabel = '') => {
      const outputTemplate = path.join(YOUTUBE_CACHE_DIR, `${safeScene}-${stamp}.%(ext)s`);
      sendProgress(0, `${attemptLabel}trying yt-dlp fallback…`);
      await withTimeout(
        new Promise((resolve, reject) => {
          const args = [
            '--no-playlist',
            '--restrict-filenames',
            '--merge-output-format',
            'mp4',
            '-f',
            'bv*[ext=mp4]+ba[ext=m4a]/b[ext=mp4]/bv*+ba/b',
            '-o',
            outputTemplate,
            url
          ];
          const proc = spawn('yt-dlp', args, { stdio: ['ignore', 'pipe', 'pipe'] });
          let stderr = '';
          proc.stdout.on('data', (data) => {
            const line = String(data || '').trim();
            if (line) sendProgress(0, `${attemptLabel}yt-dlp: ${line.slice(0, 140)}`);
          });
          proc.stderr.on('data', (data) => {
            const text = String(data || '');
            stderr += text;
            const line = text.split('\n').map((part) => part.trim()).filter(Boolean).pop();
            if (line) sendProgress(0, `${attemptLabel}yt-dlp: ${line.slice(0, 140)}`);
          });
          proc.on('error', (err) => reject(err));
          proc.on('close', (code) => {
            if (code === 0) return resolve();
            reject(new Error(stderr.trim() || `yt-dlp exited with ${code}`));
          });
        }),
        ATTEMPT_TIMEOUT_MS,
        'yt-dlp timed out.'
      );
      const prefix = `${safeScene}-${stamp}.`;
      const candidates = fs
        .readdirSync(YOUTUBE_CACHE_DIR)
        .filter((name) => name.startsWith(prefix))
        .map((name) => path.join(YOUTUBE_CACHE_DIR, name))
        .filter((full) => fs.existsSync(full))
        .sort((a, b) => fs.statSync(b).mtimeMs - fs.statSync(a).mtimeMs);
      if (!candidates.length) {
        throw new Error('yt-dlp completed but no output file was found.');
      }
      return candidates[0];
    };

    let outPath = '';
    let lastError = null;
    for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt += 1) {
      ensureNotCancelled();
      const label = `Attempt ${attempt}/${MAX_ATTEMPTS}: `;
      try {
        sendProgress(0, `${label}direct YouTube download…`);
        outPath = await tryYtdlCore(label);
        lastError = null;
        break;
      } catch (err) {
        lastError = err;
        sendProgress(0, `${label}direct failed: ${err.message}`);
        try {
          sendProgress(0, `${label}trying Invidious fallback…`);
          outPath = await tryInvidious();
          lastError = null;
          break;
        } catch (err2) {
          lastError = err2;
          sendProgress(0, `${label}Invidious failed: ${err2.message}`);
          try {
            sendProgress(0, `${label}trying Piped fallback…`);
            outPath = await tryPiped();
            lastError = null;
            break;
          } catch (err3) {
            lastError = err3;
            sendProgress(0, `${label}Piped failed: ${err3.message}`);
            try {
              outPath = await tryYtDlp(label);
              lastError = null;
              break;
            } catch (err4) {
              lastError = err4;
              sendProgress(0, `${label}yt-dlp failed: ${err4.message}`);
            }
          }
        }
      }
      if (attempt < MAX_ATTEMPTS) {
        const waitMs = 1200 * attempt;
        sendProgress(0, `${label}retrying in ${Math.round(waitMs / 1000)}s…`);
        await new Promise((resolve) => setTimeout(resolve, waitMs));
      }
    }
    if (!outPath) {
      throw lastError || new Error('YouTube download failed after retries.');
    }

    return { success: true, path: outPath };
  } catch (err) {
    return { success: false, error: err.message || 'YouTube download failed.' };
  }
});

ipcMain.handle('select-image-save-target', async (_event, payload = {}) => {
  const preferred = String(payload.defaultPath || '').trim();
  const defaultPath = preferred || app.getPath('downloads');
  try {
    const { canceled, filePaths } = await dialog.showOpenDialog({
      title: 'Choose save folder or last saved image',
      defaultPath,
      properties: ['openFile', 'openDirectory', 'createDirectory'],
      filters: [
        { name: 'Images', extensions: ['webp', 'png', 'jpg', 'jpeg'] },
        { name: 'All Files', extensions: ['*'] }
      ]
    });
    if (canceled || !Array.isArray(filePaths) || !filePaths.length) {
      return { success: false, canceled: true };
    }
    const targetPath = filePaths[0];
    const stats = fs.statSync(targetPath);
    const targetType = stats.isFile() ? 'file' : 'directory';
    const directoryPath = stats.isFile() ? path.dirname(targetPath) : targetPath;
    return { success: true, targetPath, targetType, directoryPath };
  } catch (err) {
    return { success: false, error: err.message || 'Failed to choose save target.' };
  }
});

ipcMain.handle('get-image-sequence-next-index', async (_event, payload = {}) => {
  const targetPath = String(payload.targetPath || '').trim();
  if (!targetPath) return { success: false, error: 'No save target path provided.' };

  const requestedType = String(payload.targetType || '').trim().toLowerCase();
  let targetType = requestedType === 'file' || requestedType === 'directory' ? requestedType : '';
  let directoryPath = targetPath;
  try {
    const stats = fs.statSync(targetPath);
    if (stats.isFile()) {
      targetType = 'file';
      directoryPath = path.dirname(targetPath);
    } else if (stats.isDirectory()) {
      targetType = 'directory';
      directoryPath = targetPath;
    } else {
      return { success: false, error: 'Save target must be a file or directory.' };
    }
  } catch (err) {
    return { success: false, error: err.message || 'Could not access save target.' };
  }

  const prefix = sanitizeImageSequencePrefix(payload.prefix || 'image');
  const extRaw = String(payload.extension || 'webp')
    .trim()
    .replace(/^\./, '')
    .toLowerCase();
  const extension = /^[a-z0-9]{2,6}$/.test(extRaw) ? extRaw : 'webp';
  const filenamePattern = new RegExp(`^${escapeRegExp(prefix)}_(\\d+)\\.${escapeRegExp(extension)}$`, 'i');

  let maxIndex = -1;
  try {
    const names = fs.readdirSync(directoryPath);
    for (const name of names) {
      const match = String(name || '').match(filenamePattern);
      if (!match) continue;
      const index = Number.parseInt(match[1], 10);
      if (Number.isFinite(index) && index > maxIndex) {
        maxIndex = index;
      }
    }
  } catch (err) {
    return { success: false, error: err.message || 'Could not inspect save folder.' };
  }

  return {
    success: true,
    targetType,
    directoryPath,
    prefix,
    extension,
    maxIndex,
    nextIndex: maxIndex + 1
  };
});

ipcMain.handle('save-image-file', async (_event, payload = {}) => {
  const directoryPath = String(payload.directoryPath || '').trim();
  if (!directoryPath) return { success: false, error: 'No directory path provided.' };

  const filename = sanitizeImageFilename(payload.filename || 'image.webp');
  const rawData = payload.data;
  let buffer = null;

  if (ArrayBuffer.isView(rawData)) {
    buffer = Buffer.from(rawData.buffer, rawData.byteOffset, rawData.byteLength);
  } else if (rawData instanceof ArrayBuffer) {
    buffer = Buffer.from(rawData);
  } else if (Array.isArray(rawData)) {
    buffer = Buffer.from(rawData);
  } else {
    return { success: false, error: 'Invalid image data.' };
  }

  try {
    fs.mkdirSync(directoryPath, { recursive: true });
    const filePath = path.join(directoryPath, filename);
    fs.writeFileSync(filePath, buffer);
    return { success: true, path: filePath };
  } catch (err) {
    return { success: false, error: err.message || 'Failed to save image file.' };
  }
});

ipcMain.handle('save-remote-file', async (_event, payload = {}) => {
  const { url = '', suggestedName = 'image.png' } = payload;
  if (!url) return { success: false, error: 'No URL provided' };
  try {
    const parsed = new URL(url);
    const nameFromUrl = path.basename(parsed.pathname) || suggestedName;
    const defaultPath = path.join(app.getPath('downloads'), nameFromUrl);
    const { canceled, filePath } = await dialog.showSaveDialog({
      defaultPath,
      filters: [
        { name: 'Images', extensions: ['png', 'jpg', 'jpeg', 'webp'] },
        { name: 'All Files', extensions: ['*'] }
      ]
    });
    if (canceled || !filePath) return { success: false, canceled: true };

    const res = await fetch(url);
    if (!res.ok) {
      return { success: false, error: `HTTP ${res.status}` };
    }
    const buf = Buffer.from(await res.arrayBuffer());
    fs.writeFileSync(filePath, buf);
    return { success: true, path: filePath };
  } catch (err) {
    return { success: false, error: err.message };
  }
});

ipcMain.handle('cancel-tiktok-export', async (_event, payload = {}) => {
  const runId = String(payload?.runId || '').trim();
  if (!runId) return { success: false, error: 'Missing runId.' };
  const ctx = activeTikTokExports.get(runId);
  if (!ctx) return { success: true, cancelled: 0 };
  ctx.cancelled = true;
  let cancelled = 0;
  for (const proc of ctx.ffmpegProcs || []) {
    try {
      proc.kill('SIGKILL');
      cancelled += 1;
    } catch (_err) {}
  }
  for (const controller of ctx.fetchControllers || []) {
    try {
      controller.abort();
    } catch (_err) {}
  }
  return { success: true, cancelled };
});

ipcMain.handle('export-tiktok-timeline', async (_event, payload = {}) => {
  const scenes = Array.isArray(payload.scenes) ? payload.scenes : [];
  if (!scenes.length) return { success: false, error: 'No scenes to export.' };
  const missing = scenes.filter((scene) => !scene.clip?.url);
  if (missing.length) {
    return { success: false, error: `Missing clips for ${missing.length} scene(s).` };
  }
  const width = Number(payload.width || 1080);
  const height = Number(payload.height || 1920);
  const fps = Number(payload.fps || 30);
  const audioPath = payload.audioPath || '';
  const audioMode = String(payload.audioMode || '').trim().toLowerCase();

  const downloadsDir = app.getPath('downloads');
  const safeName = String(payload.outputName || '').trim().replace(/[^\w.-]+/g, '-');
  const baseName = safeName || `tiktok-export-${Date.now()}.mp4`;
  const outputPath = path.join(downloadsDir, baseName.endsWith('.mp4') ? baseName : `${baseName}.mp4`);

  const progressTag = String(payload.progressTag || '').trim() || 'render';
  const progressRunId = String(payload.progressRunId || '').trim() || '';
  const exportDebugInfo = {
    audioPath: String(audioPath || '').trim(),
    audioMode: audioMode || 'default',
    sceneCount: scenes.length,
    keying: {
      greenSimilarity: Number(payload.overlay_green_similarity ?? 0.24),
      greenBlend: Number(payload.overlay_green_blend ?? 0.06),
      blackSimilarity: Number(payload.overlay_black_similarity ?? 0.04),
      blackBlend: Number(payload.overlay_black_blend ?? 0.01)
    }
  };
  const runIdForCancel = progressRunId;
  const exportCtx = {
    cancelled: false,
    ffmpegProcs: new Set(),
    fetchControllers: new Set()
  };
  if (runIdForCancel) {
    activeTikTokExports.set(runIdForCancel, exportCtx);
  }
  const isExportCancelled = () => !!exportCtx.cancelled;
  const ensureExportNotCancelled = () => {
    if (isExportCancelled()) throw new Error('Export reset by user.');
  };
  try {
  const totalDurationSec = scenes.reduce((sum, scene) => {
    const direct = Number(scene.duration_sec || 0);
    if (Number.isFinite(direct) && direct > 0) return sum + direct;
    const diff = (Number(scene.end_ms || 0) - Number(scene.start_ms || 0)) / 1000;
    return sum + (Number.isFinite(diff) && diff > 0 ? diff : 0);
  }, 0);
  const sendExportProgress = (percent = 0, message = '', phase = progressTag) => {
    if (!mainWindow?.webContents) return;
    mainWindow.webContents.send('tiktok-export-progress', {
      runId: progressRunId,
      tag: progressTag,
      phase,
      percent: Math.max(0, Math.min(100, Number(percent) || 0)),
      message: String(message || '')
    });
  };
  const parseFfmpegTimeSec = (line = '') => {
    const match = /time=(\d+):(\d+):(\d+(?:\.\d+)?)/.exec(line);
    if (!match) return null;
    const h = Number(match[1] || 0);
    const m = Number(match[2] || 0);
    const s = Number(match[3] || 0);
    return h * 3600 + m * 60 + s;
  };
  const parseFfmpegProgressSec = (text = '') => {
    let best = null;
    const regexes = [
      /out_time=(\d+):(\d+):(\d+(?:\.\d+)?)/g,
      /time=(\d+):(\d+):(\d+(?:\.\d+)?)/g
    ];
    regexes.forEach((rx) => {
      let match = null;
      while ((match = rx.exec(text)) !== null) {
        const h = Number(match[1] || 0);
        const m = Number(match[2] || 0);
        const s = Number(match[3] || 0);
        const total = h * 3600 + m * 60 + s;
        if (Number.isFinite(total) && (best === null || total > best)) best = total;
      }
    });
    let msMatch = null;
    const outTimeMsRx = /out_time_ms=(\d+)/g;
    while ((msMatch = outTimeMsRx.exec(text)) !== null) {
      const raw = Number(msMatch[1] || 0);
      if (!Number.isFinite(raw) || raw <= 0) continue;
      // ffmpeg progress key is named *_ms but value is microseconds in most builds.
      const sec = raw >= 1000000 ? raw / 1000000 : raw / 1000;
      if (best === null || sec > best) best = sec;
    }
    return best;
  };
  const probeHasAudioStream = (targetPath = '') =>
    new Promise((resolve) => {
      if (!targetPath || !fs.existsSync(targetPath)) {
        resolve(false);
        return;
      }
      let out = '';
      const proc = spawn(
        'ffprobe',
        ['-v', 'error', '-select_streams', 'a:0', '-show_entries', 'stream=codec_type', '-of', 'csv=p=0', targetPath],
        { stdio: ['ignore', 'pipe', 'ignore'] }
      );
      proc.stdout.on('data', (chunk) => {
        out += String(chunk || '');
      });
      proc.on('error', () => resolve(false));
      proc.on('close', (code) => {
        resolve(code === 0 && /audio/i.test(out));
      });
    });
  const probeAudioDurationSec = (targetPath = '') =>
    new Promise((resolve) => {
      if (!targetPath || !fs.existsSync(targetPath)) {
        resolve(0);
        return;
      }
      let out = '';
      const proc = spawn(
        'ffprobe',
        [
          '-v',
          'error',
          '-select_streams',
          'a:0',
          '-show_entries',
          'stream=duration',
          '-of',
          'default=noprint_wrappers=1:nokey=1',
          targetPath
        ],
        { stdio: ['ignore', 'pipe', 'ignore'] }
      );
      proc.stdout.on('data', (chunk) => {
        out += String(chunk || '');
      });
      proc.on('error', () => resolve(0));
      proc.on('close', () => {
        const value = Number(String(out || '').trim().split('\n').pop() || 0);
        resolve(Number.isFinite(value) && value > 0 ? value : 0);
      });
    });
  const ensureVoiceoverAudioInOutput = async (sourceAudioPath = audioPath) => {
    const sourcePath = String(sourceAudioPath || '').trim();
    if (!sourcePath || !fs.existsSync(sourcePath) || !fs.existsSync(outputPath)) return;
    const hasAudio = await probeHasAudioStream(outputPath);
    const srcAudioDuration = await probeAudioDurationSec(sourcePath);
    const outAudioDuration = hasAudio ? await probeAudioDurationSec(outputPath) : 0;
    const needsRepair = !hasAudio || (srcAudioDuration > 0.25 && outAudioDuration + 0.25 < srcAudioDuration);
    if (!needsRepair) return;
    const reason = !hasAudio
      ? 'Output missing audio.'
      : `Output audio is too short (${outAudioDuration.toFixed(2)}s < ${srcAudioDuration.toFixed(2)}s).`;
    sendExportProgress(99, `${reason} Remuxing ElevenLabs voiceover...`, progressTag);
    const repairedPath = path.join(
      app.getPath('temp'),
      `tiktok-audiofix-${Date.now()}-${Math.random().toString(16).slice(2, 8)}.mp4`
    );
    try {
      await runFfmpeg([
        '-i',
        outputPath,
        '-i',
        sourcePath,
        '-map',
        '0:v:0',
        '-map',
        '1:a:0',
        '-c:v',
        'copy',
        '-c:a',
        'aac',
        '-b:a',
        '192k',
        '-af',
        'aresample=async=1:first_pts=0',
        '-movflags',
        '+faststart',
        '-y',
        repairedPath
      ]);
      fs.copyFileSync(repairedPath, outputPath);
    } finally {
      try {
        if (fs.existsSync(repairedPath)) fs.unlinkSync(repairedPath);
      } catch (_err) {}
    }
  };

  const probeVideoEncoder = async (enc = '') => {
    const probeArgs = [
      '-f',
      'lavfi',
      '-i',
      `color=c=black:s=${width}x${height}:d=0.2`,
      '-frames:v',
      '1',
      '-c:v',
      enc
    ];
    if (enc === 'libx264') {
      probeArgs.splice(8, 0, '-preset', 'ultrafast');
    } else if (enc === 'mpeg4') {
      probeArgs.splice(8, 0, '-q:v', '8');
    }
    probeArgs.push('-f', 'null', '-');
    await runFfmpeg(probeArgs, {
      phase: progressTag,
      messagePrefix: `Checking encoder (${enc})...`,
      stallTimeoutMs: 12000,
      hardTimeoutMs: 45000
    });
  };

  const selectPrimaryEncoder = async () => {
    const candidates = ['libx264', 'libopenh264', 'mpeg4'];
    let lastErr = null;
    for (const enc of candidates) {
      try {
        sendExportProgress(1, `Checking encoder (${enc})...`, progressTag);
        await probeVideoEncoder(enc);
        return enc;
      } catch (err) {
        lastErr = err;
      }
    }
    throw lastErr || new Error('No working video encoder found.');
  };

  const runFfmpeg = (args, options = {}) =>
    new Promise((resolve, reject) => {
      ensureExportNotCancelled();
      const durationSec = Number(options.durationSec || 0);
      const phase = options.phase || progressTag;
      const messagePrefix = options.messagePrefix || '';
      const stallTimeoutMs = Math.max(15000, Number(options.stallTimeoutMs || 90000));
      const hardTimeoutMs = Math.max(stallTimeoutMs + 10000, Number(options.hardTimeoutMs || 20 * 60 * 1000));
      let lastPct = -1;
      const ffmpegArgs = sanitizeFfmpegArgs(['-hide_banner', '-nostats', '-progress', 'pipe:2', ...args]);
      const proc = spawn('ffmpeg', ffmpegArgs, { stdio: ['ignore', 'pipe', 'pipe'] });
      exportCtx.ffmpegProcs.add(proc);
      let err = '';
      let settled = false;
      let hardTimer = null;
      let stallTimer = null;
      let heartbeatTimer = null;
      const clearTimers = () => {
        if (hardTimer) clearTimeout(hardTimer);
        if (stallTimer) clearTimeout(stallTimer);
        if (heartbeatTimer) clearInterval(heartbeatTimer);
        hardTimer = null;
        stallTimer = null;
        heartbeatTimer = null;
        exportCtx.ffmpegProcs.delete(proc);
      };
      const killForTimeout = (reason) => {
        if (settled) return;
        settled = true;
        clearTimers();
        try {
          proc.kill('SIGKILL');
        } catch (_err) {}
        reject(new Error(reason));
      };
      const bumpStallTimer = () => {
        if (settled) return;
        if (stallTimer) clearTimeout(stallTimer);
        stallTimer = setTimeout(() => {
          killForTimeout(
            `ffmpeg stalled for ${Math.round(stallTimeoutMs / 1000)}s. ` +
              'Export stopped to avoid hanging forever. Try fewer scenes or shorter clips.'
          );
        }, stallTimeoutMs);
      };
      hardTimer = setTimeout(() => {
        killForTimeout(
          `ffmpeg exceeded ${Math.round(hardTimeoutMs / 60000)} minutes. ` +
            'Export stopped to avoid hanging forever.'
        );
      }, hardTimeoutMs);
      bumpStallTimer();
      heartbeatTimer = setInterval(() => {
        if (settled) return;
        const pct = durationSec > 0 ? Math.max(1, Math.min(99, lastPct > 0 ? lastPct : 1)) : 1;
        const heartbeatMsg = messagePrefix
          ? `${messagePrefix} (still working...)`
          : 'Rendering timeline... still working...';
        sendExportProgress(pct, heartbeatMsg, phase);
      }, 12000);
      proc.stderr.on('data', (data) => {
        if (isExportCancelled()) {
          killForTimeout('Export reset by user.');
          return;
        }
        const text = data.toString();
        err += text;
        bumpStallTimer();
        if (durationSec > 0) {
          const t = parseFfmpegProgressSec(text);
          if (t !== null) {
            const pct = Math.max(0, Math.min(99, Math.round((t / durationSec) * 100)));
            if (pct > lastPct) {
              lastPct = pct;
              sendExportProgress(
                pct,
                messagePrefix || `Rendering timeline... ${pct}%`,
                phase
              );
            }
          }
        }
      });
      proc.on('error', (error) => {
        if (settled) return;
        settled = true;
        clearTimers();
        reject(error);
      });
      proc.on('close', (code) => {
        if (settled) return;
        settled = true;
        clearTimers();
        if (code === 0) {
          if (durationSec > 0) {
            sendExportProgress(100, messagePrefix || 'Render complete.', phase);
          }
          resolve();
        }
        else reject(new Error(err || `ffmpeg exited with ${code}`));
      });
    });

  const isHttpUrl = (value = '') => /^https?:\/\//i.test(String(value || '').trim());
  const remoteAssetCache = new Map();
  let remoteAssetRoot = '';
  const ensureRemoteAssetRoot = () => {
    if (remoteAssetRoot) return remoteAssetRoot;
    remoteAssetRoot = fs.mkdtempSync(path.join(app.getPath('temp'), 'tiktok-export-remote-'));
    return remoteAssetRoot;
  };
  const inferRemoteExt = (url = '', fallback = '.bin') => {
    try {
      const parsed = new URL(url);
      const ext = path.extname(parsed.pathname || '').toLowerCase();
      if (ext && ext.length <= 8) return ext;
    } catch (_err) {}
    return fallback;
  };
  const cacheRemoteAsset = async (url = '', label = 'asset') => {
    const raw = String(url || '').trim();
    if (!isHttpUrl(raw)) return raw;
    if (remoteAssetCache.has(raw)) return remoteAssetCache.get(raw);
    ensureExportNotCancelled();
    const tmpRoot = ensureRemoteAssetRoot();
    const ext = inferRemoteExt(raw, '.bin');
    const outPath = path.join(tmpRoot, `${label}-${Date.now()}-${Math.random().toString(16).slice(2, 8)}${ext}`);
    const controller = new AbortController();
    exportCtx.fetchControllers.add(controller);
    const timeout = setTimeout(() => controller.abort(), 180000);
    try {
      const res = await fetch(raw, { redirect: 'follow', signal: controller.signal });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      ensureExportNotCancelled();
      const buf = Buffer.from(await res.arrayBuffer());
      ensureExportNotCancelled();
      fs.writeFileSync(outPath, buf);
      remoteAssetCache.set(raw, outPath);
      return outPath;
    } finally {
      exportCtx.fetchControllers.delete(controller);
      clearTimeout(timeout);
    }
  };
  const localizeRemoteSceneMedia = async () => {
    const urls = new Set();
    scenes.forEach((scene) => {
      const clipUrl = String(scene?.clip?.url || '').trim();
      const overlayUrl = String(scene?.overlay_url || '').trim();
      const avatarAudioUrl = String(scene?.avatar_audio_url || '').trim();
      if (isHttpUrl(clipUrl)) urls.add(clipUrl);
      if (isHttpUrl(overlayUrl)) urls.add(overlayUrl);
      if (isHttpUrl(avatarAudioUrl)) urls.add(avatarAudioUrl);
    });
    const total = urls.size;
    if (!total) return;
    sendExportProgress(1, `Caching ${total} remote media file(s)...`, progressTag);
    let done = 0;
    const map = new Map();
    for (const url of urls) {
      ensureExportNotCancelled();
      const local = await cacheRemoteAsset(url, 'media');
      map.set(url, local);
      done += 1;
      const pct = Math.min(12, Math.max(1, Math.round((done / total) * 12)));
      sendExportProgress(pct, `Caching media ${done}/${total}...`, progressTag);
    }
    scenes.forEach((scene) => {
      const clipUrl = String(scene?.clip?.url || '').trim();
      const overlayUrl = String(scene?.overlay_url || '').trim();
      const avatarAudioUrl = String(scene?.avatar_audio_url || '').trim();
      if (clipUrl && map.has(clipUrl) && scene.clip) {
        scene.clip = { ...scene.clip, url: map.get(clipUrl) };
      }
      if (overlayUrl && map.has(overlayUrl)) {
        scene.overlay_url = map.get(overlayUrl);
      }
      if (avatarAudioUrl && map.has(avatarAudioUrl)) {
        scene.avatar_audio_url = map.get(avatarAudioUrl);
      }
    });
  };
  try {
    await localizeRemoteSceneMedia();
  } catch (err) {
    return {
      success: false,
      error: `Failed to cache remote media before export: ${err.message || 'unknown error'}`
    };
  }

  const hasOverlay = scenes.some((scene) => scene.overlay_url);
  const preferAvatarClipAudio = audioMode === 'avatar_clips';
  const runFallback = async (initialErr) => {
    const tmpRoot = fs.mkdtempSync(path.join(app.getPath('temp'), 'tiktok-export-'));
    const segments = [];
    const tryEncoders = ['libx264', 'libopenh264', 'mpeg4'];
    let encoder = '';
    let lastError = initialErr;
    const getSceneDurationSecSafe = (scene = {}) => {
      const rawDuration =
        Number(scene.duration_sec || 0) || (Number(scene.end_ms || 0) - Number(scene.start_ms || 0)) / 1000;
      const safeRaw = Number.isFinite(rawDuration) ? rawDuration : 0;
      const capped = Math.max(0.2, Math.min(20, safeRaw || 0.2));
      return capped;
    };
    const encodeSegment = async (scene, idx, enc) => {
      const duration = getSceneDurationSecSafe(scene);
      const durationStr = duration.toFixed(3);
      const segmentPath = path.join(tmpRoot, `segment-${idx}.mp4`);
      const segmentArgs = [];
      if (scene.clip?.type === 'image') {
        segmentArgs.push('-loop', '1', '-t', durationStr, '-i', scene.clip.url);
      } else {
        segmentArgs.push('-i', scene.clip.url);
      }
      const overlayUrl = scene.overlay_url || '';
      if (overlayUrl) {
        const isImage = /\.(png|jpe?g|webp)$/i.test(String(overlayUrl).split('?')[0] || '');
        if (isImage) {
          segmentArgs.push('-loop', '1', '-t', durationStr, '-i', overlayUrl);
        } else {
          segmentArgs.push('-stream_loop', '-1', '-i', overlayUrl);
        }
      }
      const overlayScale = Number(scene.overlay_scale || payload.overlay_scale || 0.28);
      const overlayMargin = Number(scene.overlay_margin || payload.overlay_margin || 0.04);
      const overlayW = Math.max(80, Math.round(width * overlayScale));
      const overlayMarginPx = Math.max(8, Math.round(width * overlayMargin));
      const baseFilter = `scale=${width}:${height}:force_original_aspect_ratio=increase,crop=${width}:${height},setsar=1`;
      let vf = baseFilter;
      if (overlayUrl) {
        const overlayMode = scene.overlay_mode || payload.overlay_mode || 'screen';
        if (overlayMode === 'greenscreen' || overlayMode === 'greenscreen_black') {
          const clamp = (value, min, max) => Math.max(min, Math.min(max, Number(value)));
          const greenSimilarity = clamp(
            scene.overlay_green_similarity ?? payload.overlay_green_similarity ?? 0.24,
            0.05,
            0.45
          );
          const greenBlend = clamp(
            scene.overlay_green_blend ?? payload.overlay_green_blend ?? 0.06,
            0,
            0.2
          );
          const blackSimilarity = clamp(
            scene.overlay_black_similarity ?? payload.overlay_black_similarity ?? 0.04,
            0.005,
            0.2
          );
          const blackBlend = clamp(
            scene.overlay_black_blend ?? payload.overlay_black_blend ?? 0.01,
            0,
            0.12
          );
          const keyFilter =
            overlayMode === 'greenscreen_black'
              ? `colorkey=0x00FF00:${greenSimilarity.toFixed(3)}:${greenBlend.toFixed(3)},colorkey=0x000000:${blackSimilarity.toFixed(3)}:${blackBlend.toFixed(3)}`
              : `colorkey=0x00FF00:${greenSimilarity.toFixed(3)}:${greenBlend.toFixed(3)}`;
          vf =
            `[0:v]${baseFilter}[base];` +
            `[1:v]scale=${overlayW}:-1,format=rgba,${keyFilter}[ovl];` +
            `[base][ovl]overlay=${overlayMarginPx}:${height}-overlay_h-${overlayMarginPx}:format=auto[v]`;
        } else {
          const blendMode = overlayMode === 'screen' ? 'screen' : 'normal';
          vf =
            `[0:v]${baseFilter}[base];` +
            `[1:v]scale=${overlayW}:-1,format=rgba[ovl];` +
            `[ovl]pad=${width}:${height}:${overlayMarginPx}:${height}-overlay_h-${overlayMarginPx}:color=0x00000000[ovlp];` +
            `[base][ovlp]blend=all_mode=${blendMode}:all_opacity=1[v]`;
        }
      }
      if (overlayUrl) {
        segmentArgs.push('-filter_complex', vf, '-map', '[v]');
      } else {
        segmentArgs.push('-vf', vf);
      }
      segmentArgs.push(
        '-r',
        String(fps),
        '-fps_mode',
        'cfr',
        '-threads',
        '0',
        '-c:v',
        enc
      );
      if (enc === 'libx264') {
        segmentArgs.push(
          '-preset',
          'ultrafast',
          '-tune',
          'zerolatency',
          '-g',
          String(Math.max(24, Math.round(fps * 2))),
          '-keyint_min',
          String(Math.max(12, Math.round(fps))),
          '-sc_threshold',
          '0'
        );
      } else if (enc === 'mpeg4') {
        segmentArgs.push('-q:v', '7');
      }
      segmentArgs.push(
        '-b:v',
        '3M',
        '-maxrate',
        '3M',
        '-bufsize',
        '6M',
        '-an',
        '-pix_fmt',
        'yuv420p',
        '-t',
        durationStr,
        '-movflags',
        '+faststart',
        '-y',
        segmentPath
      );
      const segmentHardTimeoutMs = Math.max(30000, Math.min(90000, Math.round(15000 + duration * 3000)));
      await runFfmpeg(segmentArgs, {
        phase: progressTag,
        messagePrefix: `Rendering segment ${idx + 1}/${scenes.length}...`,
        stallTimeoutMs: 25000,
        hardTimeoutMs: segmentHardTimeoutMs
      });
      return segmentPath;
    };
    const encodePlaceholderSegment = async (scene, idx, enc) => {
      const duration = getSceneDurationSecSafe(scene);
      const durationStr = duration.toFixed(3);
      const segmentPath = path.join(tmpRoot, `segment-${idx}-placeholder.mp4`);
      const args = [
        '-f',
        'lavfi',
        '-i',
        `color=c=black:s=${width}x${height}:d=${durationStr}`,
        '-r',
        String(fps),
        '-fps_mode',
        'cfr',
        '-threads',
        '0',
        '-c:v',
        enc
      ];
      if (enc === 'libx264') {
        args.push(
          '-preset',
          'ultrafast',
          '-tune',
          'zerolatency',
          '-g',
          String(Math.max(24, Math.round(fps * 2))),
          '-keyint_min',
          String(Math.max(12, Math.round(fps))),
          '-sc_threshold',
          '0'
        );
      } else if (enc === 'mpeg4') {
        args.push('-q:v', '8');
      }
      args.push('-pix_fmt', 'yuv420p', '-t', durationStr, '-movflags', '+faststart', '-y', segmentPath);
      await runFfmpeg(args, {
        phase: progressTag,
        messagePrefix: `Recovering segment ${idx + 1}/${scenes.length}...`,
        stallTimeoutMs: 20000,
        hardTimeoutMs: 60000
      });
      return segmentPath;
    };
    const encodeSilenceAudioSegment = async (idx, durationSec = 0.2) => {
      const duration = Math.max(0.2, Number(durationSec) || 0.2);
      const durationStr = duration.toFixed(3);
      const outPath = path.join(tmpRoot, `audio-${idx}-silence.m4a`);
      await runFfmpeg(
        [
          '-f',
          'lavfi',
          '-i',
          'anullsrc=channel_layout=stereo:sample_rate=48000',
          '-t',
          durationStr,
          '-c:a',
          'aac',
          '-b:a',
          '192k',
          '-ar',
          '48000',
          '-ac',
          '2',
          '-y',
          outPath
        ],
        {
          phase: progressTag,
          messagePrefix: `Preparing audio ${idx + 1}/${scenes.length}...`,
          stallTimeoutMs: 20000,
          hardTimeoutMs: 60000
        }
      );
      return outPath;
    };
    const encodeAvatarAudioSegment = async (scene, idx) => {
      const duration = getSceneDurationSecSafe(scene);
      const durationStr = duration.toFixed(3);
      const outPath = path.join(tmpRoot, `audio-${idx}.m4a`);
      const rawAudioSource = String(
        scene?.avatar_audio_url ||
          scene?.overlay_url ||
          (String(scene?.clip?.provider || '').toLowerCase() === 'avatar' ? scene?.clip?.url || '' : '')
      ).trim();
      const source = rawAudioSource;
      if (!source || /\.(png|jpe?g|webp)(\?|$)/i.test(source)) {
        return encodeSilenceAudioSegment(idx, duration);
      }
      try {
        await runFfmpeg(
          [
            '-i',
            source,
            '-vn',
            '-af',
            `apad,atrim=0:${durationStr},asetpts=N/SR/TB`,
            '-c:a',
            'aac',
            '-b:a',
            '192k',
            '-ar',
            '48000',
            '-ac',
            '2',
            '-y',
            outPath
          ],
          {
            phase: progressTag,
            messagePrefix: `Extracting Step 7 audio ${idx + 1}/${scenes.length}...`,
            stallTimeoutMs: 25000,
            hardTimeoutMs: 90000
          }
        );
        return outPath;
      } catch (_err) {
        return encodeSilenceAudioSegment(idx, duration);
      }
    };
    const buildAvatarClipAudioTrack = async () => {
      const audioSegments = [];
      for (let i = 0; i < scenes.length; i += 1) {
        ensureExportNotCancelled();
        const segPath = await encodeAvatarAudioSegment(scenes[i], i);
        audioSegments.push(segPath);
      }
      if (!audioSegments.length) return '';
      const listPath = path.join(tmpRoot, 'audio-concat.txt');
      fs.writeFileSync(listPath, audioSegments.map((p) => `file '${p.replace(/'/g, "'\\''")}'`).join('\n'));
      const trackPath = path.join(tmpRoot, 'avatar-audio-track.m4a');
      await runFfmpeg(
        [
          '-f',
          'concat',
          '-safe',
          '0',
          '-i',
          listPath,
          '-c:a',
          'aac',
          '-b:a',
          '192k',
          '-ar',
          '48000',
          '-ac',
          '2',
          '-af',
          'aresample=async=1:first_pts=0',
          '-y',
          trackPath
        ],
        {
          phase: progressTag,
          messagePrefix: 'Combining Step 7 clip audio...',
          stallTimeoutMs: 30000,
          hardTimeoutMs: 120000
        }
      );
      return trackPath;
    };

    try {
      for (const enc of tryEncoders) {
        try {
          sendExportProgress(13, `Checking encoder (${enc})...`, progressTag);
          await probeVideoEncoder(enc);
          encoder = enc;
          break;
        } catch (segmentErr) {
          lastError = segmentErr;
        }
      }
      if (!encoder) throw lastError;
      sendExportProgress(14, `Rendering segment 1/${scenes.length}...`, progressTag);
      try {
        const firstSeg = await encodeSegment(scenes[0], 0, encoder);
        segments.push(firstSeg);
      } catch (firstErr) {
        lastError = firstErr;
        sendExportProgress(14, `Scene 1 failed. Using placeholder segment...`, progressTag);
        const placeholder = await encodePlaceholderSegment(scenes[0], 0, encoder);
        segments.push(placeholder);
      }
      for (let i = 1; i < scenes.length; i += 1) {
        const startedPct = Math.min(94, Math.max(14, Math.round((i / Math.max(1, scenes.length)) * 92)));
        sendExportProgress(startedPct, `Rendering segment ${i + 1}/${scenes.length}...`, progressTag);
        try {
          const segPath = await encodeSegment(scenes[i], i, encoder);
          segments.push(segPath);
        } catch (segErr) {
          lastError = segErr;
          sendExportProgress(startedPct, `Scene ${i + 1} failed. Using placeholder segment...`, progressTag);
          const placeholder = await encodePlaceholderSegment(scenes[i], i, encoder);
          segments.push(placeholder);
        }
        const pct = Math.min(94, Math.round((segments.length / Math.max(1, scenes.length)) * 92));
        sendExportProgress(pct, `Rendered segment ${segments.length}/${scenes.length}.`, progressTag);
      }
      const listPath = path.join(tmpRoot, 'concat.txt');
      fs.writeFileSync(listPath, segments.map((p) => `file '${p.replace(/'/g, "'\\''")}'`).join('\n'));
      const concatOutput = path.join(tmpRoot, 'concat.mp4');
      sendExportProgress(95, 'Combining rendered segments...', progressTag);
      const concatArgs = [
        '-f',
        'concat',
        '-safe',
        '0',
        '-fflags',
        '+genpts',
        '-i',
        listPath,
        '-vf',
        `fps=${fps},format=yuv420p`,
        '-r',
        String(fps),
        '-fps_mode',
        'cfr',
        '-c:v',
        encoder,
        '-b:v',
        '3M',
        '-maxrate',
        '3M',
        '-bufsize',
        '6M',
        '-an'
      ];
      if (encoder === 'libx264') {
        concatArgs.push(
          '-preset',
          'ultrafast',
          '-tune',
          'zerolatency',
          '-g',
          String(Math.max(24, Math.round(fps * 2))),
          '-keyint_min',
          String(Math.max(12, Math.round(fps))),
          '-sc_threshold',
          '0'
        );
      } else if (encoder === 'mpeg4') {
        concatArgs.push('-q:v', '7');
      }
      concatArgs.push('-movflags', '+faststart', '-y', concatOutput);
      await runFfmpeg(concatArgs, {
        phase: progressTag,
        messagePrefix: 'Combining rendered segments...',
        stallTimeoutMs: 35000,
        hardTimeoutMs: 180000
      });
      let selectedAudioPath = '';
      if (preferAvatarClipAudio) {
        sendExportProgress(97, 'Building soundtrack from Step 7 avatar clips...', progressTag);
        selectedAudioPath = await buildAvatarClipAudioTrack();
      }
      if (!selectedAudioPath && audioPath && fs.existsSync(audioPath)) {
        selectedAudioPath = audioPath;
      }
      if (selectedAudioPath) {
        sendExportProgress(98, 'Muxing final audio track...', progressTag);
        await runFfmpeg([
          '-i',
          concatOutput,
          '-i',
          selectedAudioPath,
          '-map',
          '0:v:0',
          '-map',
          '1:a:0',
          '-c:v',
          'copy',
          '-c:a',
          'aac',
          '-b:a',
          '192k',
          '-af',
          'aresample=async=1:first_pts=0',
          '-movflags',
          '+faststart',
          '-y',
          outputPath
        ]);
      } else {
        fs.copyFileSync(concatOutput, outputPath);
      }
      await ensureVoiceoverAudioInOutput(selectedAudioPath || audioPath);
      sendExportProgress(100, 'Timeline export complete.', progressTag);
      return {
        success: true,
        path: outputPath,
        fallback: true,
        debug: {
          ...exportDebugInfo,
          hasOverlay,
          selectedAudioPath: selectedAudioPath || ''
        }
      };
    } catch (fallbackErr) {
      return { success: false, error: fallbackErr.message || 'ffmpeg failed' };
    }
  };

  if (hasOverlay || preferAvatarClipAudio) {
    return runFallback(new Error(hasOverlay ? 'Overlay enabled' : 'Avatar clip audio mode'));
  }

  const args = [];
  const filterParts = [];
  const concatInputs = [];
  let primaryEncoder = 'libx264';
  try {
    primaryEncoder = await selectPrimaryEncoder();
  } catch (encoderErr) {
    return runFallback(encoderErr);
  }
  scenes.forEach((scene, idx) => {
    const duration =
      Math.max(0.2, Number(scene.duration_sec || 0) || (Number(scene.end_ms || 0) - Number(scene.start_ms || 0)) / 1000);
    const durationStr = duration.toFixed(3);
    if (scene.clip?.type === 'image') {
      args.push('-loop', '1', '-t', durationStr, '-i', scene.clip.url);
      filterParts.push(
        `[${idx}:v]scale=${width}:${height}:force_original_aspect_ratio=increase,` +
          `crop=${width}:${height},setsar=1[v${idx}]`
      );
    } else {
      args.push('-i', scene.clip.url);
      filterParts.push(
        `[${idx}:v]trim=0:${durationStr},setpts=PTS-STARTPTS,` +
          `scale=${width}:${height}:force_original_aspect_ratio=increase,` +
          `crop=${width}:${height},setsar=1[v${idx}]`
      );
    }
    concatInputs.push(`[v${idx}]`);
  });

  const videoCount = scenes.length;
  if (audioPath) {
    args.push('-i', audioPath);
  }

  const filterComplex = `${filterParts.join(';')};${concatInputs.join('')}concat=n=${videoCount}:v=1:a=0[vout]`;
  args.push('-filter_complex', filterComplex, '-map', '[vout]');
  if (audioPath) {
    args.push('-map', `${videoCount}:a`);
  }
  args.push(
    '-r',
    String(fps),
    '-fps_mode',
    'cfr',
    '-c:v',
    primaryEncoder,
    '-b:v',
    '3M',
    '-maxrate',
    '3M',
    '-bufsize',
    '6M',
    '-pix_fmt',
    'yuv420p'
  );
  if (primaryEncoder === 'libx264') {
    args.push('-preset', 'ultrafast', '-tune', 'zerolatency');
  } else if (primaryEncoder === 'mpeg4') {
    args.push('-q:v', '7');
  }
  if (audioPath) {
    args.push('-c:a', 'aac', '-b:a', '192k', '-af', 'aresample=async=1:first_pts=0');
  }
  args.push('-movflags', '+faststart');
  args.push('-y', outputPath);

  try {
    sendExportProgress(1, 'Starting ffmpeg render...', progressTag);
    await runFfmpeg(args, {
      durationSec: totalDurationSec,
      phase: progressTag,
      messagePrefix: 'Rendering timeline...'
    });
    await ensureVoiceoverAudioInOutput();
    sendExportProgress(100, 'Timeline export complete.', progressTag);
    return {
      success: true,
      path: outputPath,
      debug: {
        ...exportDebugInfo,
        hasOverlay: false
      }
    };
  } catch (err) {
    return runFallback(err);
  }
  } finally {
    if (runIdForCancel) {
      activeTikTokExports.delete(runIdForCancel);
    }
  }
});
