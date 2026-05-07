import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  DWClient,
  EventAck,
  TOPIC_ROBOT
} from 'dingtalk-stream';
import {
  getCacheSnapshot,
  listProjects,
  refreshCodexCache
} from './codex-data.js';
import { runCodexTurn } from './codex-runner.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(__dirname, '..');
const STATE_PATH = path.join(ROOT_DIR, '.codexmobile', 'state', 'dingtalk-sessions.json');

const CLIENT_ID = envValue('DINGTALK_CLIENT_ID', 'DINGTALK_APP_KEY', 'DINGTALK_APPKEY');
const CLIENT_SECRET = envValue('DINGTALK_CLIENT_SECRET', 'DINGTALK_APP_SECRET', 'DINGTALK_APPSECRET');
const DEFAULT_PROJECT_PATH = envValue('CODEXMOBILE_DINGTALK_PROJECT_PATH', 'DINGTALK_CODEX_PROJECT_PATH');
const DEFAULT_PROJECT_ID = envValue('CODEXMOBILE_DINGTALK_PROJECT_ID', 'DINGTALK_CODEX_PROJECT_ID');
const SESSION_SCOPE = enumEnv('CODEXMOBILE_DINGTALK_SESSION_SCOPE', ['user', 'conversation'], 'user');
const GROUP_REQUIRE_MENTION = truthyEnv(process.env.CODEXMOBILE_DINGTALK_GROUP_REQUIRE_MENTION, true);
const DEFAULT_MODEL = envValue('CODEXMOBILE_DINGTALK_MODEL', 'DINGTALK_CODEX_MODEL');
const DEFAULT_REASONING = envValue('CODEXMOBILE_DINGTALK_REASONING', 'DINGTALK_CODEX_REASONING') || 'medium';
const DEFAULT_PERMISSION_MODE =
  enumEnv('CODEXMOBILE_DINGTALK_PERMISSION_MODE', ['default', 'acceptEdits'], 'default');
const ALLOWED_STAFF_IDS = csvSet(process.env.CODEXMOBILE_DINGTALK_ALLOWED_STAFF_IDS || process.env.DINGTALK_ALLOWED_STAFF_IDS);
const STATUS_UPDATES = truthyEnv(process.env.CODEXMOBILE_DINGTALK_STATUS_UPDATES, false);
const DEBUG = truthyEnv(process.env.CODEXMOBILE_DINGTALK_DEBUG, false);

const MAX_REPLY_CHARS = Number(process.env.CODEXMOBILE_DINGTALK_MAX_REPLY_CHARS || 3800);
const RUNS = new Map();
let state = emptyState();
let cachedAccessToken = { value: '', expiresAt: 0 };

function envValue(...keys) {
  for (const key of keys) {
    const value = String(process.env[key] || '').trim();
    if (value) {
      return value;
    }
  }
  return '';
}

function enumEnv(key, allowed, fallback) {
  const value = String(process.env[key] || '').trim();
  return allowed.includes(value) ? value : fallback;
}

function truthyEnv(value, fallback = false) {
  const text = String(value ?? '').trim().toLowerCase();
  if (!text) {
    return fallback;
  }
  return ['1', 'true', 'yes', 'on'].includes(text);
}

function csvSet(value) {
  return new Set(
    String(value || '')
      .split(',')
      .map((item) => item.trim())
      .filter(Boolean)
  );
}

function emptyState() {
  return { version: 1, sessions: {} };
}

async function loadState() {
  try {
    const raw = await fs.readFile(STATE_PATH, 'utf8');
    const parsed = JSON.parse(raw);
    state = {
      version: 1,
      sessions: parsed?.sessions && typeof parsed.sessions === 'object' ? parsed.sessions : {}
    };
  } catch (error) {
    if (error.code !== 'ENOENT') {
      console.warn('[dingtalk] Failed to read state:', error.message);
    }
    state = emptyState();
  }
}

async function saveState() {
  await fs.mkdir(path.dirname(STATE_PATH), { recursive: true });
  await fs.writeFile(STATE_PATH, JSON.stringify(state, null, 2), 'utf8');
}

function parseRobotMessage(raw) {
  try {
    return JSON.parse(raw || '{}');
  } catch {
    return {};
  }
}

function messageText(message) {
  if (message?.msgtype === 'text') {
    return String(message.text?.content || '').trim();
  }
  return '';
}

function cleanText(text) {
  return String(text || '')
    .replace(/^@\S+\s*/g, '')
    .trim();
}

function isGroupMessage(message) {
  return String(message?.conversationType || '') === '2';
}

function shouldHandleMessage(message) {
  if (!message?.senderStaffId) {
    return false;
  }
  if (ALLOWED_STAFF_IDS.size && !ALLOWED_STAFF_IDS.has(message.senderStaffId)) {
    return false;
  }
  if (isGroupMessage(message) && GROUP_REQUIRE_MENTION && message.isInAtList === false) {
    return false;
  }
  return true;
}

function sessionKey(message) {
  const conversationId = String(message.conversationId || 'unknown-conversation');
  if (SESSION_SCOPE === 'conversation') {
    return conversationId;
  }
  return `${conversationId}:${message.senderStaffId || message.senderId || 'unknown-user'}`;
}

function sessionLabel(message) {
  return message.senderNick || message.senderStaffId || message.senderId || 'DingTalk user';
}

function ensureDingTalkSession(key, message) {
  const existing = state.sessions[key] || {};
  const next = {
    key,
    label: existing.label || sessionLabel(message),
    conversationId: message.conversationId || existing.conversationId || '',
    senderStaffId: message.senderStaffId || existing.senderStaffId || '',
    projectId: existing.projectId || '',
    projectPath: existing.projectPath || '',
    codexSessionId: existing.codexSessionId || '',
    updatedAt: new Date().toISOString()
  };
  state.sessions[key] = next;
  return next;
}

function defaultProject() {
  const projects = listProjects();
  if (DEFAULT_PROJECT_ID) {
    const byId = projects.find((project) => project.id === DEFAULT_PROJECT_ID);
    if (byId) {
      return byId;
    }
  }
  if (DEFAULT_PROJECT_PATH) {
    const resolved = path.resolve(DEFAULT_PROJECT_PATH);
    const byPath = projects.find((project) => path.resolve(project.path) === resolved);
    return byPath || {
      id: crypto.createHash('sha1').update(resolved.toLowerCase()).digest('hex').slice(0, 16),
      name: path.basename(resolved) || resolved,
      path: resolved,
      trusted: true
    };
  }
  return projects[0] || {
    id: 'codexmobile',
    name: path.basename(ROOT_DIR),
    path: ROOT_DIR,
    trusted: true
  };
}

function selectedProject(dingSession) {
  const projects = listProjects();
  if (dingSession.projectId) {
    const byId = projects.find((project) => project.id === dingSession.projectId);
    if (byId) {
      return byId;
    }
  }
  if (dingSession.projectPath) {
    const resolved = path.resolve(dingSession.projectPath);
    const byPath = projects.find((project) => path.resolve(project.path) === resolved);
    if (byPath) {
      return byPath;
    }
    return {
      id: crypto.createHash('sha1').update(resolved.toLowerCase()).digest('hex').slice(0, 16),
      name: path.basename(resolved) || resolved,
      path: resolved,
      trusted: true
    };
  }
  return defaultProject();
}

function formatProjects() {
  const projects = listProjects();
  if (!projects.length) {
    return 'No Codex projects were found. Set CODEXMOBILE_DINGTALK_PROJECT_PATH to a workspace path.';
  }
  return projects
    .map((project, index) => `${index + 1}. ${project.name}\n${project.path}\nID: ${project.id}`)
    .join('\n\n');
}

function findProject(selector) {
  const value = String(selector || '').trim();
  const projects = listProjects();
  const index = Number(value);
  if (Number.isInteger(index) && index >= 1 && index <= projects.length) {
    return projects[index - 1];
  }
  const byId = projects.find((project) => project.id === value);
  if (byId) {
    return byId;
  }
  const resolved = path.resolve(value);
  const byPath = projects.find((project) => path.resolve(project.path) === resolved);
  if (byPath) {
    return byPath;
  }
  if (value.includes(path.sep) || value.includes('/') || value.includes('\\')) {
    return {
      id: crypto.createHash('sha1').update(resolved.toLowerCase()).digest('hex').slice(0, 16),
      name: path.basename(resolved) || resolved,
      path: resolved,
      trusted: true
    };
  }
  return null;
}

function helpText() {
  return [
    'CodexMobile DingTalk bot commands:',
    '/help - show this help',
    '/projects - list Codex projects',
    '/use <number|id|path> - select a project for this DingTalk session',
    '/new - start a new Codex thread for this DingTalk session',
    '',
    'Send any other text to ask Codex to work in the selected project.'
  ].join('\n');
}

function splitReply(text) {
  const value = String(text || '').trim() || '(empty reply)';
  const chunks = [];
  for (let index = 0; index < value.length; index += MAX_REPLY_CHARS) {
    chunks.push(value.slice(index, index + MAX_REPLY_CHARS));
  }
  return chunks;
}

async function accessToken(client) {
  if (cachedAccessToken.value && cachedAccessToken.expiresAt > Date.now() + 60_000) {
    return cachedAccessToken.value;
  }
  const token = await client.getAccessToken();
  cachedAccessToken = {
    value: token,
    expiresAt: Date.now() + 90 * 60 * 1000
  };
  return token;
}

async function reply(client, message, text) {
  if (!message.sessionWebhook) {
    console.warn('[dingtalk] Cannot reply: sessionWebhook missing.');
    return;
  }
  const token = await accessToken(client);
  for (const chunk of splitReply(text)) {
    const response = await fetch(message.sessionWebhook, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-acs-dingtalk-access-token': token
      },
      body: JSON.stringify({
        msgtype: 'text',
        text: { content: chunk },
        at: {
          atUserIds: message.senderStaffId ? [message.senderStaffId] : [],
          isAtAll: false
        }
      })
    });
    if (!response.ok) {
      const body = await response.text().catch(() => '');
      throw new Error(`DingTalk reply failed: ${response.status} ${body.slice(0, 300)}`);
    }
  }
}

async function handleCommand(client, message, dingSession, text) {
  if (text === '/help') {
    await reply(client, message, helpText());
    return true;
  }
  if (text === '/projects') {
    await reply(client, message, formatProjects());
    return true;
  }
  if (text === '/new') {
    dingSession.codexSessionId = '';
    dingSession.updatedAt = new Date().toISOString();
    await saveState();
    await reply(client, message, 'Started a new Codex thread for this DingTalk session.');
    return true;
  }
  if (text.startsWith('/use ')) {
    const project = findProject(text.slice('/use '.length));
    if (!project) {
      await reply(client, message, 'Project not found. Use /projects to list available projects.');
      return true;
    }
    dingSession.projectId = project.id;
    dingSession.projectPath = project.path;
    dingSession.codexSessionId = '';
    dingSession.updatedAt = new Date().toISOString();
    await saveState();
    await reply(client, message, `Selected project: ${project.name}\n${project.path}`);
    return true;
  }
  return false;
}

function enqueue(key, task) {
  const previous = RUNS.get(key) || Promise.resolve();
  const next = previous.catch(() => undefined).then(task);
  RUNS.set(key, next.finally(() => {
    if (RUNS.get(key) === next) {
      RUNS.delete(key);
    }
  }));
  return next;
}

async function runCodexForDingTalk(client, message, dingSession, text) {
  const project = selectedProject(dingSession);
  const config = getCacheSnapshot().config || {};
  let latestAssistant = '';
  let finalSent = false;
  const turnId = crypto.randomUUID();

  await reply(client, message, `Codex started in ${project.name}.`);

  const finalSessionId = await runCodexTurn(
    {
      sessionId: dingSession.codexSessionId || null,
      projectPath: project.path,
      message: [
        text,
        '',
        'DingTalk reply requirements:',
        'Reply concisely. Avoid long command logs unless they are necessary for the user.'
      ].join('\n'),
      model: DEFAULT_MODEL || config.model || 'gpt-5.5',
      reasoningEffort: DEFAULT_REASONING,
      permissionMode: DEFAULT_PERMISSION_MODE,
      turnId
    },
    async (event) => {
      if (event.type === 'thread-started' && event.sessionId) {
        dingSession.codexSessionId = event.sessionId;
        dingSession.projectId = project.id;
        dingSession.projectPath = project.path;
        dingSession.updatedAt = new Date().toISOString();
        await saveState();
      }
      if (event.type === 'assistant-update' && event.content) {
        latestAssistant = event.content;
      }
      if (STATUS_UPDATES && event.type === 'status-update' && event.label) {
        console.log(`[dingtalk] ${event.label}`);
      }
      if (event.type === 'chat-error') {
        finalSent = true;
        await reply(client, message, `Codex failed: ${event.error || 'unknown error'}`);
      }
    }
  );

  if (finalSessionId) {
    dingSession.codexSessionId = finalSessionId;
    dingSession.projectId = project.id;
    dingSession.projectPath = project.path;
  }
  dingSession.updatedAt = new Date().toISOString();
  await saveState();
  await refreshCodexCache().catch((error) => {
    console.warn('[dingtalk] Failed to refresh Codex cache after run:', error.message);
  });

  if (!finalSent) {
    await reply(client, message, latestAssistant || 'Codex finished, but no assistant text was returned.');
  }
}

async function handleRobotMessage(client, downstream) {
  const message = parseRobotMessage(downstream.data);
  if (!shouldHandleMessage(message)) {
    return;
  }

  const text = cleanText(messageText(message));
  if (!text) {
    await reply(client, message, 'Only text messages are supported in this DingTalk bridge for now.');
    return;
  }

  const key = sessionKey(message);
  const dingSession = ensureDingTalkSession(key, message);

  if (await handleCommand(client, message, dingSession, text)) {
    return;
  }

  await enqueue(key, async () => {
    await runCodexForDingTalk(client, message, dingSession, text);
  });
}

async function main() {
  if (!CLIENT_ID || !CLIENT_SECRET) {
    console.error('Missing DINGTALK_CLIENT_ID/DINGTALK_CLIENT_SECRET.');
    process.exitCode = 1;
    return;
  }

  await loadState();
  await refreshCodexCache();

  const client = new DWClient({
    clientId: CLIENT_ID,
    clientSecret: CLIENT_SECRET,
    debug: DEBUG,
    keepAlive: true
  });

  client.registerCallbackListener(TOPIC_ROBOT, async (downstream) => {
    const messageId = downstream.headers?.messageId;
    if (messageId) {
      client.socketCallBackResponse(messageId, { status: EventAck.SUCCESS });
    }
    handleRobotMessage(client, downstream).catch((error) => {
      console.error('[dingtalk] Failed to handle robot message:', error);
    });
  });

  client
    .registerAllEventListener(() => ({ status: EventAck.SUCCESS }))
    .connect();

  console.log('[dingtalk] CodexMobile DingTalk Stream bot started.');
}

main().catch((error) => {
  console.error('[dingtalk] Failed to start:', error);
  process.exitCode = 1;
});
