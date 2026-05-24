const API_BASE = 'http://localhost:8080/api';
const DEMO_VIDEO_URL = 'https://interactive-examples.mdn.mozilla.net/media/cc0-videos/flower.mp4';
const PLACEHOLDER_COVER = 'https://images.unsplash.com/photo-1492684223066-81342ee5ff30?auto=format&fit=crop&w=900&q=80';
const AUTH_KEY = 'douyin-lite-auth';
const USER_KEY = 'douyin-lite-user';
const LIBRARY_KEY = 'nova-lite-library';
const PASSWORD_KEY = 'nova-lite-password';
const HISTORY_KEY = 'nova-lite-history';
const WATCH_LATER_KEY = 'nova-lite-watch-later';
const AI_CHAT_KEY = 'nova-ai-chat';
const SIDEBAR_COLLAPSED_KEY = 'nova-sidebar-collapsed:v2';
const NOTIFICATION_READ_KEY = 'nova-notification-read';
const LOGIN_CODE_COOLDOWN_KEY = 'nova-login-code-cooldown-until';
const LOGIN_CODE_COOLDOWN_MS = 60_000;
const RECOMMEND_TRANSITION_MS = 520;
const RECOMMEND_WHEEL_THRESHOLD = 72;
const savedAuth = readJson(AUTH_KEY, null);

const fallbackVideos = [
  {
    id: 'v1001',
    title: '校园球场的三分球瞬间',
    author: '蓝莓妹妹',
    authorAvatar: avatarUrl('蓝莓妹妹'),
    videoUrl: DEMO_VIDEO_URL,
    coverUrl: 'https://images.unsplash.com/photo-1546519638-68e109498ffc?auto=format&fit=crop&w=900&q=80',
    category: '体育',
    tags: ['校园', '篮球', '热血'],
    reason: '你最近常看运动和校园内容',
    views: 875900,
    likes: 26900,
    comments: 943,
    shares: 472,
    collected: false,
    live: false,
    duration: '03:20'
  },
  {
    id: 'v1002',
    title: '三分钟看懂实时推荐链路',
    author: '架构笔记',
    authorAvatar: avatarUrl('架构笔记'),
    videoUrl: DEMO_VIDEO_URL,
    coverUrl: 'https://images.unsplash.com/photo-1515879218367-8466d910aaa4?auto=format&fit=crop&w=900&q=80',
    category: '知识',
    tags: ['Flink', '推荐系统', '后端'],
    reason: '你的 AI 和后端兴趣标签匹配',
    views: 128000,
    likes: 9300,
    comments: 611,
    shares: 305,
    collected: false,
    live: false,
    duration: '05:07'
  },
  {
    id: 'v1003',
    title: '周末 livehouse 片段',
    author: '夜航船',
    authorAvatar: avatarUrl('夜航船'),
    videoUrl: DEMO_VIDEO_URL,
    coverUrl: 'https://images.unsplash.com/photo-1501386761578-eac5c94b800a?auto=format&fit=crop&w=900&q=80',
    category: '音乐',
    tags: ['音乐', '现场', '同城'],
    reason: '同城热度正在上升',
    views: 378000,
    likes: 40100,
    comments: 1788,
    shares: 894,
    collected: false,
    live: true,
    duration: '07:52'
  },
  {
    id: 'v1004',
    title: '晚饭后散步看到的城市光',
    author: '城市漫游者',
    authorAvatar: avatarUrl('城市漫游者'),
    videoUrl: DEMO_VIDEO_URL,
    coverUrl: 'https://images.unsplash.com/photo-1519501025264-65ba15a82390?auto=format&fit=crop&w=900&q=80',
    category: '生活vlog',
    tags: ['城市', 'vlog', '夜景'],
    reason: '相似用户正在收藏',
    views: 87000,
    likes: 5200,
    comments: 205,
    shares: 118,
    collected: false,
    live: false,
    duration: '04:12'
  },
  {
    id: 'v1005',
    title: '杭州西湖晨雾',
    author: '旅行小满',
    authorAvatar: avatarUrl('旅行小满'),
    videoUrl: DEMO_VIDEO_URL,
    coverUrl: 'https://images.unsplash.com/photo-1500530855697-b586d89ba3ee?auto=format&fit=crop&w=900&q=80',
    category: '旅行',
    tags: ['旅行', '晨雾', '风景'],
    reason: '热门推荐',
    views: 540000,
    likes: 69000,
    comments: 3220,
    shares: 1610,
    collected: false,
    live: false,
    duration: '05:15'
  },
  {
    id: 'v1006',
    title: '厨房里复刻一碗番茄面',
    author: '火火日记',
    authorAvatar: avatarUrl('火火日记'),
    videoUrl: DEMO_VIDEO_URL,
    coverUrl: 'https://images.unsplash.com/photo-1498837167922-ddd27525d352?auto=format&fit=crop&w=900&q=80',
    category: '美食',
    tags: ['美食', '下班后', '一人食'],
    reason: '你的生活内容兴趣升温',
    views: 164000,
    likes: 14200,
    comments: 531,
    shares: 280,
    collected: false,
    live: false,
    duration: '02:46'
  }
];

const fallbackUser = {
  id: 'u10001',
  nickname: '苏七月.',
  account: 'creator_demo',
  avatar: avatarUrl('苏七月'),
  bio: '不接商务。记录校园、游戏、技术和生活里的小片段。',
  douyinId: '1166680377',
  location: '贵州 遵义',
  age: '20岁',
  tags: ['校园', 'AI', '游戏', '生活vlog'],
  followers: 130,
  following: 278,
  likes: 315,
  collections: 42
};

const navGroups = [
  [
    ['home', '精选', 'sparkles'],
    ['recommend', '推荐', 'compass'],
    ['ai', 'AI搜索', 'ai']
  ],
  [
    ['follow', '关注', 'users'],
    ['profile', '我的', 'user']
  ],
  [
    ['live', '直播', 'tv'],
    ['cinema', '放映厅', 'film'],
    ['drama', '短剧', 'play'],
    ['upload', '上传', 'upload']
  ]
];

const VIDEO_CATEGORIES = ['全部', '公开课', '游戏', '二次元', '音乐', '影视', '美食', '知识', '小剧场', '生活vlog', '体育', '旅行', '亲子', '动物', '三农', '汽车'];
const UPLOAD_CATEGORIES = VIDEO_CATEGORIES.filter(category => category !== '全部');
const categories = VIDEO_CATEGORIES;
const PROFILE_INTEREST_CATEGORIES = categories.filter(category => category !== '全部');

const state = {
  view: 'home',
  activePanel: null,
  activeCategory: '全部',
  videos: fallbackVideos,
  recommendVideos: fallbackVideos,
  followVideos: [],
  currentIndex: 0,
  user: readJson(USER_KEY, fallbackUser),
  myWorks: [],
  library: cleanLibrary(readJson(libraryStorageKey(savedAuth), null)),
  history: readJson(historyStorageKey(savedAuth), []),
  commentsByVideo: {},
  searchKeyword: '',
  uploadStatus: '选择视频后即可上传，上传成功会自动出现在个人主页作品里。',
  backendOnline: false,
  lastApiError: '',
  toast: '',
  showLogin: false,
  loginMode: 'code',
  loginDraftAccount: '',
  loginCodeCooldownUntil: Number(readJson(LOGIN_CODE_COOLDOWN_KEY, 0)) || 0,
  profileTab: 'works',
  profileWorkFilter: 'public',
  profileOwner: null,
  profileOwnerWorks: [],
  authorProfiles: {},
  detailVideoId: null,
  detailReturnView: 'home',
  sidebarCollapsed: readJson(SIDEBAR_COLLAPSED_KEY, true),
  aiQuestion: '',
  aiAnswer: '',
  aiResults: [],
  aiMessages: normalizedAiMessages(readJson(AI_CHAT_KEY, defaultAiMessages())),
  aiLoading: false,
  notificationOpen: false,
  notificationTab: 'all',
  readNotifications: readJson(notificationReadStorageKey(savedAuth), []),
  directMessages: [],
  activeChatId: null,
  activeChatUser: null,
  activeChatMessages: [],
  chatLoading: false,
  recommendPanel: null,
  recommendScene: 'recommend',
  recommendTransition: null,
  followFeedEnded: false,
  avatarMenuView: 'main',
  editingProfile: false,
  voiceSearching: false,
  auth: savedAuth
};

const app = document.querySelector('#app');

function readJson(key, fallback) {
  try {
    const raw = localStorage.getItem(key);
    return raw ? JSON.parse(raw) : fallback;
  } catch {
    return fallback;
  }
}

function writeJson(key, value) {
  localStorage.setItem(key, JSON.stringify(value));
}

function loginCodeCooldownRemainingMs() {
  const remaining = Number(state.loginCodeCooldownUntil || 0) - Date.now();
  if (remaining > 0) {
    return remaining;
  }
  if (state.loginCodeCooldownUntil) {
    state.loginCodeCooldownUntil = 0;
    localStorage.removeItem(LOGIN_CODE_COOLDOWN_KEY);
  }
  return 0;
}

function loginCodeCooldownSeconds() {
  return Math.ceil(loginCodeCooldownRemainingMs() / 1000);
}

function updateLoginCodeButtons() {
  const seconds = loginCodeCooldownSeconds();
  document.querySelectorAll('[data-send-code]').forEach(button => {
    button.disabled = seconds > 0;
    button.classList.toggle('is-cooling', seconds > 0);
    button.textContent = seconds > 0 ? `${seconds}s后重试` : '获取验证码';
  });
}

function ensureLoginCodeCooldownTicker() {
  if (window.__novaLoginCodeCooldownTimer || loginCodeCooldownRemainingMs() <= 0) {
    updateLoginCodeButtons();
    return;
  }
  window.__novaLoginCodeCooldownTimer = window.setInterval(() => {
    updateLoginCodeButtons();
    if (loginCodeCooldownRemainingMs() <= 0) {
      window.clearInterval(window.__novaLoginCodeCooldownTimer);
      window.__novaLoginCodeCooldownTimer = null;
      updateLoginCodeButtons();
    }
  }, 1000);
}

function startLoginCodeCooldown() {
  state.loginCodeCooldownUntil = Date.now() + LOGIN_CODE_COOLDOWN_MS;
  writeJson(LOGIN_CODE_COOLDOWN_KEY, state.loginCodeCooldownUntil);
  updateLoginCodeButtons();
  ensureLoginCodeCooldownTicker();
}

function defaultAiMessages() {
  return [
    {
    id: 'welcome',
    role: 'assistant',
    content: '你好，有什么可以帮你的吗？',
    createdAt: new Date().toISOString()
    }
  ];
}

function normalizeAiContent(content) {
  return String(content || '')
    .replaceAll('DeepSeek AI', 'noval')
    .replaceAll('DeepSeek', 'noval');
}

function normalizedAiMessages(messages) {
  return (messages || []).map(message => ({
    ...message,
    content: normalizeAiContent(message.content),
    createdAt: normalizeAiCreatedAt(message.createdAt)
  }));
}

function normalizeAiCreatedAt(value) {
  if (!value || value === '现在') {
    return new Date().toISOString();
  }
  return value;
}

function persistAiMessages() {
  const messages = normalizedAiMessages(state.aiMessages || []).slice(-30);
  state.aiMessages = messages;
  writeJson(AI_CHAT_KEY, messages);
}

function aiMessage(role, content, extra = {}) {
  return {
    id: `ai-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
    role,
    content,
    createdAt: new Date().toISOString(),
    ...extra
  };
}

function uniqueVideos(videos) {
  return (videos || []).filter((video, index, source) => video?.id && source.findIndex(item => item?.id === video.id) === index);
}

function emptyLibrary() {
  return { liked: [], collected: [], watchLater: [] };
}

function isSeededDemoLibrary(library) {
  const ids = list => (list || []).map(item => item?.id).join(',');
  return ids(library?.liked) === ids(fallbackVideos.slice(0, 4))
    && ids(library?.collected) === ids(fallbackVideos.slice(2, 6));
}

function cleanLibrary(library) {
  if (!library || isSeededDemoLibrary(library)) {
    return emptyLibrary();
  }
  return {
    liked: uniqueVideos(library.liked || []),
    collected: uniqueVideos(library.collected || []),
    watchLater: uniqueVideos(library.watchLater || library.later || [])
  };
}

function libraryStorageKey(auth = state?.auth) {
  const identity = auth?.userId || auth?.account || 'guest';
  return `${LIBRARY_KEY}:${identity}`;
}

function historyStorageKey(auth = state?.auth) {
  const identity = auth?.userId || auth?.account || 'guest';
  return `${HISTORY_KEY}:${identity}`;
}

function watchLaterStorageKey(auth = state?.auth) {
  const identity = auth?.userId || auth?.account || 'guest';
  return `${WATCH_LATER_KEY}:${identity}`;
}

function notificationReadStorageKey(auth = state?.auth) {
  const identity = auth?.userId || auth?.account || 'guest';
  return `${NOTIFICATION_READ_KEY}:${identity}`;
}

function userStorageKey(auth = state?.auth) {
  const identity = auth?.userId || auth?.account || 'guest';
  return `${USER_KEY}:${identity}`;
}

function userStorageKeyByAccount(account) {
  return `${USER_KEY}:account:${String(account || '').trim()}`;
}

function passwordStorageKey(auth = state?.auth) {
  const identity = auth?.userId || auth?.account || 'guest';
  return `${PASSWORD_KEY}:${identity}`;
}

function passwordStorageKeyByAccount(account) {
  return `${PASSWORD_KEY}:account:${String(account || '').trim()}`;
}

async function api(path, options = {}, fallback = null) {
  try {
    const response = await fetch(`${API_BASE}${path}`, {
      headers: options.body instanceof FormData ? undefined : { 'Content-Type': 'application/json' },
      ...options
    });
    const payload = await response.json().catch(() => null);
    if (!response.ok) {
      state.lastApiError = payload?.message || `${response.status} ${response.statusText}`;
      state.backendOnline = true;
      return fallback;
    }
    state.lastApiError = '';
    state.backendOnline = true;
    return payload?.data;
  } catch {
    state.lastApiError = '';
    state.backendOnline = false;
    return fallback;
  }
}

function avatarUrl(seed) {
  return `https://api.dicebear.com/9.x/initials/svg?seed=${encodeURIComponent(seed)}`;
}

function escapeAttr(value) {
  return String(value || '')
    .replaceAll('&', '&amp;')
    .replaceAll('"', '&quot;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;');
}

function escapeHtml(value) {
  return String(value || '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;');
}

function isSafeLink(url) {
  return /^https?:\/\//i.test(String(url || '').trim());
}

function renderMarkdownInline(value) {
  const raw = String(value || '');
  const codeTokens = [];
  let text = raw.replace(/`([^`]+)`/g, (_, code) => {
    const token = `@@CODE_${codeTokens.length}@@`;
    codeTokens.push(`<code>${escapeHtml(code)}</code>`);
    return token;
  });

  const linkTokens = [];
  text = text.replace(/\[([^\]]+)]\(([^)\s]+)\)/g, (match, label, url) => {
    const safeUrl = String(url || '').trim();
    if (!isSafeLink(safeUrl)) {
      return match;
    }
    const token = `@@LINK_${linkTokens.length}@@`;
    linkTokens.push(`<a href="${escapeAttr(safeUrl)}" target="_blank" rel="noreferrer">${renderMarkdownInline(label)}</a>`);
    return token;
  });

  text = escapeHtml(text)
    .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
    .replace(/__([^_]+)__/g, '<strong>$1</strong>')
    .replace(/\*([^*]+)\*/g, '<em>$1</em>')
    .replace(/_([^_]+)_/g, '<em>$1</em>');

  codeTokens.forEach((html, index) => {
    text = text.replaceAll(`@@CODE_${index}@@`, html);
  });
  linkTokens.forEach((html, index) => {
    text = text.replaceAll(`@@LINK_${index}@@`, html);
  });
  return text;
}

function renderMarkdown(value) {
  const lines = String(value || '').replace(/\r\n/g, '\n').split('\n');
  const html = [];
  let paragraph = [];
  let listType = '';

  const closeParagraph = () => {
    if (!paragraph.length) {
      return;
    }
    html.push(`<p>${paragraph.map(renderMarkdownInline).join('<br>')}</p>`);
    paragraph = [];
  };

  const closeList = () => {
    if (!listType) {
      return;
    }
    html.push(`</${listType}>`);
    listType = '';
  };

  const openList = type => {
    closeParagraph();
    if (listType !== type) {
      closeList();
      html.push(`<${type}>`);
      listType = type;
    }
  };

  lines.forEach(line => {
    const trimmed = line.trim();
    if (!trimmed) {
      closeParagraph();
      closeList();
      return;
    }

    const heading = trimmed.match(/^(#{1,6})\s+(.+)$/);
    if (heading) {
      closeParagraph();
      closeList();
      const level = heading[1].length;
      html.push(`<h${level}>${renderMarkdownInline(heading[2])}</h${level}>`);
      return;
    }

    const ordered = trimmed.match(/^\d+\.\s+(.+)$/);
    if (ordered) {
      openList('ol');
      html.push(`<li>${renderMarkdownInline(ordered[1])}</li>`);
      return;
    }

    const unordered = trimmed.match(/^[-*]\s+(.+)$/);
    if (unordered) {
      openList('ul');
      html.push(`<li>${renderMarkdownInline(unordered[1])}</li>`);
      return;
    }

    closeList();
    paragraph.push(trimmed);
  });

  closeParagraph();
  closeList();
  return html.join('');
}

function cacheSafeImageUrl(url) {
  const text = String(url || '');
  if (!text || text.includes('X-Amz-Signature')) {
    return text;
  }
  return `${text}${text.includes('?') ? '&' : '?'}v=${Date.now()}`;
}

function videoPreviewUrl(url, seconds = 0.8) {
  const text = String(url || '');
  if (!text || text.includes('#t=')) {
    return text;
  }
  return `${text}#t=${seconds}`;
}

function isSetValue(value) {
  const text = String(value || '').trim();
  return Boolean(text && text !== '未设置');
}

function isGarbled(value) {
  return /[�]|鍩|绉|鐭|鏁|涓|杩|闊|澶|瀹/.test(String(value || ''));
}

function cleanVideos(videos, fallback = fallbackVideos) {
  if (!Array.isArray(videos) || !videos.length || isGarbled(videos[0]?.title)) {
    return fallback;
  }
  return videos.map((video, index) => {
    const backup = fallback[index % fallback.length] || fallbackVideos[index % fallbackVideos.length] || {};
    return {
      ...backup,
      ...video,
      authorAvatar: video.authorAvatar || backup.authorAvatar || avatarUrl(video.author || '作者'),
      videoUrl: video.videoUrl || backup.videoUrl || DEMO_VIDEO_URL,
      coverUrl: video.coverUrl || '',
      duration: video.duration || backup.duration || '03:00',
      tags: Array.isArray(video.tags) ? video.tags : (backup.tags || [])
    };
  });
}

function cleanUser(user) {
  if (!user || isGarbled(user.nickname)) {
    return fallbackUser;
  }
  return {
    ...fallbackUser,
    ...user,
    avatar: user.avatar || avatarUrl(user.nickname || fallbackUser.nickname)
  };
}

function formatNumber(value) {
  const number = Number(value) || 0;
  if (number >= 10000) {
    return `${(number / 10000).toFixed(number >= 100000 ? 0 : 1)}万`;
  }
  return String(number);
}

function icon(name) {
  const icons = {
    ai: '<path d="M4 14a8 8 0 0 1 16 0"/><path d="M9 14v-2a3 3 0 0 1 6 0v2"/><path d="M8 18h8"/><path d="M12 6V3"/><path d="M5 8 3 6"/><path d="m19 8 2-2"/>',
    arrowLeft: '<path d="M19 12H5"/><path d="m12 19-7-7 7-7"/>',
    arrowUp: '<path d="M12 19V5"/><path d="m5 12 7-7 7 7"/>',
    bell: '<path d="M18 8a6 6 0 0 0-12 0c0 7-3 7-3 9h18c0-2-3-2-3-9"/><path d="M13.7 21a2 2 0 0 1-3.4 0"/>',
    bookmark: '<path d="M19 21 12 17 5 21V5a2 2 0 0 1 2-2h10a2 2 0 0 1 2 2z"/>',
    calendar: '<path d="M8 2v4"/><path d="M16 2v4"/><rect x="3" y="4" width="18" height="18" rx="2"/><path d="M3 10h18"/>',
    camera: '<path d="M14.5 4 16 7h3a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h3l1.5-3z"/><circle cx="12" cy="13" r="3"/>',
    chevron: '<path d="m9 18 6-6-6-6"/>',
    code: '<path d="m16 18 6-6-6-6"/><path d="m8 6-6 6 6 6"/>',
    compass: '<path d="m16.2 7.8-2.1 6.3-6.3 2.1 2.1-6.3z"/><circle cx="12" cy="12" r="10"/>',
    fileText: '<path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><path d="M14 2v6h6"/><path d="M16 13H8"/><path d="M16 17H8"/><path d="M10 9H8"/>',
    film: '<rect x="3" y="5" width="18" height="14" rx="2"/><path d="M7 5v14"/><path d="M17 5v14"/><path d="M3 9h4"/><path d="M17 9h4"/><path d="M3 15h4"/><path d="M17 15h4"/>',
    friend: '<path d="M16 21v-2a4 4 0 0 0-3-3.87"/><path d="M7 21v-2a4 4 0 0 1 3-3.87"/><circle cx="12" cy="7" r="4"/><path d="M5 8H3"/><path d="M21 8h-2"/>',
    game: '<path d="M6 12h4"/><path d="M8 10v4"/><path d="M15 13h.01"/><path d="M18 11h.01"/><rect x="2" y="7" width="20" height="10" rx="4"/>',
    grid: '<rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/>',
    heart: '<path d="M20.8 4.6a5.5 5.5 0 0 0-7.8 0L12 5.6l-1-1a5.5 5.5 0 0 0-7.8 7.8l1 1L12 21l7.8-7.6 1-1a5.5 5.5 0 0 0 0-7.8z"/>',
    history: '<path d="M3 12a9 9 0 1 0 3-6.7"/><path d="M3 3v6h6"/><path d="M12 7v5l3 2"/>',
    home: '<path d="m3 11 9-8 9 8"/><path d="M5 10v10h14V10"/><path d="M9 20v-6h6v6"/>',
    image: '<rect x="3" y="3" width="18" height="18" rx="2"/><circle cx="8.5" cy="8.5" r="1.5"/><path d="m21 15-5-5L5 21"/>',
    languages: '<path d="m5 8 6 6"/><path d="m4 14 6-6 2-3"/><path d="M2 5h12"/><path d="M7 2h1"/><path d="m22 22-5-10-5 10"/><path d="M14 18h6"/>',
    lock: '<rect x="5" y="11" width="14" height="10" rx="2"/><path d="M8 11V7a4 4 0 0 1 8 0v4"/>',
    logOut: '<path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4"/><path d="m16 17 5-5-5-5"/><path d="M21 12H9"/>',
    menu: '<path d="M4 6h16"/><path d="M4 12h16"/><path d="M4 18h16"/>',
    message: '<path d="M21 15a4 4 0 0 1-4 4H8l-5 3V7a4 4 0 0 1 4-4h10a4 4 0 0 1 4 4z"/>',
    mic: '<path d="M12 2a3 3 0 0 0-3 3v7a3 3 0 0 0 6 0V5a3 3 0 0 0-3-3z"/><path d="M19 10v2a7 7 0 0 1-14 0v-2"/><path d="M12 19v3"/>',
    pause: '<path d="M8 5v14"/><path d="M16 5v14"/>',
    play: '<path d="M8 5v14l11-7z"/>',
    plus: '<path d="M12 5v14"/><path d="M5 12h14"/>',
    search: '<circle cx="11" cy="11" r="8"/><path d="m21 21-4.3-4.3"/>',
    share: '<path d="M4 12v7a1 1 0 0 0 1 1h14a1 1 0 0 0 1-1v-7"/><path d="m16 6-4-4-4 4"/><path d="M12 2v13"/>',
    star: '<path d="m12 2 3.09 6.26L22 9.27l-5 4.87L18.18 21 12 17.77 5.82 21 7 14.14l-5-4.87 6.91-1.01z"/>',
    settings: '<circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.7 1.7 0 0 0 .3 1.9l.1.1a2 2 0 1 1-2.8 2.8l-.1-.1a1.7 1.7 0 0 0-1.9-.3 1.7 1.7 0 0 0-1 1.6V21a2 2 0 1 1-4 0v-.2a1.7 1.7 0 0 0-1-1.6 1.7 1.7 0 0 0-1.9.3l-.1.1a2 2 0 1 1-2.8-2.8l.1-.1a1.7 1.7 0 0 0 .3-1.9 1.7 1.7 0 0 0-1.6-1H3a2 2 0 1 1 0-4h.2a1.7 1.7 0 0 0 1.6-1 1.7 1.7 0 0 0-.3-1.9l-.1-.1A2 2 0 1 1 7.2 4l.1.1a1.7 1.7 0 0 0 1.9.3 1.7 1.7 0 0 0 1-1.6V3a2 2 0 1 1 4 0v.2a1.7 1.7 0 0 0 1 1.6 1.7 1.7 0 0 0 1.9-.3l.1-.1A2 2 0 1 1 20 7.2l-.1.1a1.7 1.7 0 0 0-.3 1.9 1.7 1.7 0 0 0 1.6 1H21a2 2 0 1 1 0 4h-.2a1.7 1.7 0 0 0-1.4 1z"/>',
    sparkles: '<path d="m12 3 1.9 4.1L18 9l-4.1 1.9L12 15l-1.9-4.1L6 9l4.1-1.9z"/><path d="m19 14 .9 2.1L22 17l-2.1.9L19 20l-.9-2.1L16 17l2.1-.9z"/><path d="m5 14 .9 2.1L8 17l-2.1.9L5 20l-.9-2.1L2 17l2.1-.9z"/>',
    tv: '<rect x="3" y="7" width="18" height="13" rx="2"/><path d="m8 3 4 4 4-4"/>',
    trash: '<path d="M3 6h18"/><path d="M8 6V4h8v2"/><path d="M19 6l-1 14H6L5 6"/><path d="M10 11v5"/><path d="M14 11v5"/>',
    upload: '<path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><path d="m17 8-5-5-5 5"/><path d="M12 3v12"/>',
    user: '<path d="M20 21a8 8 0 0 0-16 0"/><circle cx="12" cy="7" r="4"/>',
    users: '<path d="M17 21v-2a4 4 0 0 0-4-4H5a4 4 0 0 0-4 4v2"/><circle cx="9" cy="7" r="4"/><path d="M23 21v-2a4 4 0 0 0-3-3.87"/><path d="M16 3.13a4 4 0 0 1 0 7.75"/>',
    zap: '<path d="M13 2 3 14h8l-1 8 11-14h-8z"/>',
    x: '<path d="M18 6 6 18"/><path d="m6 6 12 12"/>'
  };
  return `<svg viewBox="0 0 24 24" aria-hidden="true">${icons[name] || icons.play}</svg>`;
}

function showToast(message) {
  state.toast = message;
  render();
  window.clearTimeout(showToast.timer);
  showToast.timer = window.setTimeout(() => {
    state.toast = '';
    render();
  }, 1800);
}

function isLoggedIn() {
  return Boolean(state.auth?.token);
}

async function loadInitialData() {
  const [user, backendProfile] = await Promise.all([
    api('/users/me', {}, null),
    savedAuth?.userId ? api(`/users/${encodeURIComponent(savedAuth.userId)}/profile?viewerId=${encodeURIComponent(savedAuth.userId)}`, {}, null) : null,
    reloadVideoData(savedAuth)
  ]);

  const savedUser = readJson(userStorageKey(), readJson(USER_KEY, null));
  state.user = isLoggedIn()
    ? cleanUser({
        ...(savedUser || {}),
        ...(backendProfile || {}),
        id: savedAuth?.userId || backendProfile?.userId || savedUser?.id,
        account: savedAuth?.account || backendProfile?.account || savedUser?.account
      })
    : cleanUser(user);
  if (isLoggedIn()) {
    writeJson(USER_KEY, state.user);
    writeJson(userStorageKey(), state.user);
    writeJson(userStorageKeyByAccount(state.user.account), state.user);
  }
  const savedLibrary = readJson(libraryStorageKey(), null);
  const backendLibrary = savedAuth?.userId ? await api(`/users/${encodeURIComponent(savedAuth.userId)}/library`, {}, null) : null;
  state.library = cleanLibrary(backendLibrary || savedLibrary);
  state.history = uniqueVideos((backendLibrary?.history || readJson(historyStorageKey(), []))).slice(0, 100);
  state.readNotifications = readJson(notificationReadStorageKey(), []);
  if (!state.library.watchLater?.length) {
    state.library.watchLater = uniqueVideos(readJson(watchLaterStorageKey(), []));
  }
  await loadDirectMessages();
  render();
  recordCurrentViewVideo();
}

async function reloadVideoData(auth = state.auth) {
  const feedPath = auth?.userId
    ? `/videos/feed?scene=home&userId=${encodeURIComponent(auth.userId)}`
    : '/videos/feed';
  const worksPath = auth?.userId
    ? `/users/${encodeURIComponent(auth.userId)}/works`
    : null;
  const [videos, works] = await Promise.all([
    api(feedPath, {}, null),
    worksPath ? api(worksPath, {}, []) : []
  ]);
  state.myWorks = cleanVideos(works, []);
  state.videos = cleanVideos(videos);
}

async function reloadRecommendVideos(auth = state.auth) {
  const feedPath = auth?.userId
    ? `/videos/feed?scene=recommend&userId=${encodeURIComponent(auth.userId)}`
    : '/videos/feed?scene=recommend';
  const videos = await api(feedPath, {}, []);
  state.recommendVideos = cleanVideos(videos, state.videos);
  return state.recommendVideos;
}

async function reloadFollowVideos() {
  if (!isLoggedIn()) {
    state.followVideos = [];
    return [];
  }
  const videos = await api(`/videos/feed?scene=follow&userId=${encodeURIComponent(state.auth.userId)}`, {}, []);
  state.followVideos = cleanVideos(videos, []);
  return state.followVideos;
}

async function loadDirectMessages() {
  if (!isLoggedIn()) {
    state.directMessages = [];
    return [];
  }
  const messages = await api(`/social/messages?userId=${encodeURIComponent(state.auth.userId)}`, {}, []);
  state.directMessages = Array.isArray(messages) ? messages : [];
  return state.directMessages;
}

async function loadChatThread(targetUserId) {
  if (!isLoggedIn() || !targetUserId) {
    state.activeChatMessages = [];
    return [];
  }
  state.chatLoading = true;
  render();
  const messages = await api(
    `/social/messages/${encodeURIComponent(targetUserId)}?viewerId=${encodeURIComponent(state.auth.userId)}`,
    {},
    []
  );
  state.activeChatMessages = Array.isArray(messages) ? messages : [];
  state.chatLoading = false;
  await loadDirectMessages();
  render();
  scrollChatToBottom();
  return state.activeChatMessages;
}

function filteredVideos() {
  const sourceVideos = state.view === 'recommend' && state.recommendScene === 'follow'
    ? state.followVideos
    : state.view === 'recommend' && state.recommendScene !== 'follow'
      ? state.recommendVideos
    : state.videos;
  const byCategory = state.activeCategory === '全部'
    ? sourceVideos
    : sourceVideos.filter(video => video.category === state.activeCategory || video.tags?.includes(state.activeCategory));

  if (!state.searchKeyword.trim()) {
    return byCategory;
  }
  const keyword = state.searchKeyword.trim().toLowerCase();
  return byCategory.filter(video => [
    video.title,
    video.author,
    video.category,
    ...(video.tags || [])
  ].join(' ').toLowerCase().includes(keyword));
}

function fillCategorySlots(videos, count) {
  const label = state.activeCategory === '全部' ? '精选' : state.activeCategory;
  const unique = uniqueVideos(videos || []).slice(0, count);
  return [
    ...unique,
    ...Array.from({ length: Math.max(0, count - unique.length) }, (_, index) => ({
      id: `placeholder-${label}-${index}`,
      title: `${label}内容待发布`,
      author: 'nova',
      category: label,
      tags: [label, '待发布'],
      reason: '这个分类的视频还不够，发布后会显示在这里。',
      placeholder: true
    }))
  ];
}

function parseVideoTags(raw, category = '') {
  const parts = String(raw || '')
    .split(/[#,，、\s]+/)
    .map(tag => tag.trim())
    .filter(Boolean);
  const normalizedParts = String(raw || '')
    .split(new RegExp('[#,\\s\\uFF0C\\u3001]+'))
    .map(tag => tag.trim())
    .filter(Boolean);
  return [category, ...normalizedParts]
    .filter(Boolean)
    .filter((tag, index, list) => list.indexOf(tag) === index)
    .slice(0, 8);
  return [category, ...parts]
    .filter(Boolean)
    .filter((tag, index, list) => list.indexOf(tag) === index)
    .slice(0, 8);
}

function currentVideo() {
  return state.videos[state.currentIndex] || state.videos[0] || fallbackVideos[0];
}

function allKnownVideos() {
  const videos = [
    ...state.myWorks,
    ...state.videos,
    ...(state.recommendVideos || []),
    ...(state.library.liked || []),
    ...(state.library.collected || []),
    ...(state.library.watchLater || []),
    ...(state.history || []),
    ...fallbackVideos
  ];
  return videos.filter((video, index, source) => source.findIndex(item => item.id === video.id) === index);
}

function profileVideos() {
  if (state.profileTab === 'private') {
    state.profileTab = 'works';
    state.profileWorkFilter = 'private';
  }
  const sourceWorks = visibleProfileWorks();
  if (!isOwnProfile()) {
    return sourceWorks.filter(video => video.visibility !== 'private');
  }
  if (state.profileTab === 'liked') {
    return state.library.liked || [];
  }
  if (state.profileTab === 'collected') {
    return state.library.collected || [];
  }
  if (state.profileTab === 'history') {
    return state.history || [];
  }
  if (state.profileTab === 'later') {
    return state.library.watchLater || [];
  }
  if (state.profileTab === 'works' && state.profileWorkFilter === 'private') {
    return sourceWorks.filter(video => video.visibility === 'private');
  }
  const publicWorks = sourceWorks.filter(video => video.visibility !== 'private');
  return publicWorks;
}

function profileTabLabel() {
  if (state.profileTab === 'history') {
    return '观看历史';
  }
  if (state.profileTab === 'later') {
    return '稍后再看';
  }
  if (state.profileTab === 'liked') {
    return '喜欢';
  }
  if (state.profileTab === 'collected') {
    return '收藏';
  }
  if (state.profileTab === 'private') {
    return '私密作品';
  }
  return '作品';
}

function detailVideo() {
  return allKnownVideos().find(video => video.id === state.detailVideoId) || currentVideo();
}

function isVideoLiked(videoId) {
  return Boolean((state.library.liked || []).some(video => video.id === videoId));
}

function isVideoCollected(videoId) {
  return Boolean((state.library.collected || []).some(video => video.id === videoId));
}

function isVideoInWatchLater(videoId) {
  return Boolean((state.library.watchLater || []).some(video => video.id === videoId));
}

function isSystemVideoDescription(value) {
  const text = String(value || '').trim();
  return !text
    || /^User uploaded video\.?$/i.test(text)
    || /^Local media synchronized from MinIO\.?$/i.test(text)
    || /^Published from nova\.?$/i.test(text);
}

function videoIntro(video) {
  const reason = String(video?.reason || '').trim();
  if (!isSystemVideoDescription(reason)) {
    return reason;
  }
  return '';
}

function videoTagList(video) {
  return (video?.tags || [])
    .map(tag => String(tag || '').trim())
    .filter(Boolean)
    .filter((tag, index, list) => list.indexOf(tag) === index)
    .slice(0, 8);
}

function renderVideoSummary(video) {
  const tags = videoTagList(video);
  const intro = videoIntro(video);
  return `
    <section class="bili-summary">
      ${intro ? `<p>${escapeHtml(intro)}</p>` : ''}
      ${tags.length ? `<div>${tags.map(tag => `<span>#${escapeHtml(tag)}</span>`).join('')}</div>` : ''}
    </section>
  `;
}

function isOwnProfile() {
  return !state.profileOwner || state.profileOwner.id === state.auth?.userId;
}

function visibleProfileUser() {
  return isOwnProfile() ? state.user : state.profileOwner;
}

function visibleProfileWorks() {
  return isOwnProfile() ? state.myWorks : state.profileOwnerWorks;
}

function authorBioFallback(authorName = 'nova') {
  const name = String(authorName || 'nova').trim();
  return `${name} 正在 nova 分享自己的创作与生活。`;
}

function normalizeAuthorBio(profile, video) {
  const bio = String(profile?.bio || '').trim();
  if (bio && !/Local media synchronized from MinIO/i.test(bio) && bio !== video?.reason) {
    return bio;
  }
  return authorBioFallback(profile?.nickname || video?.author);
}

function authorProfileFor(video) {
  const authorId = video?.authorId;
  return authorId ? state.authorProfiles?.[authorId] : null;
}

function authorBioForVideo(video) {
  const profile = authorProfileFor(video);
  if (!profile) {
    return '';
  }
  return normalizeAuthorBio(profile, video);
}

async function loadAuthorProfileForVideo(video) {
  const authorId = video?.authorId;
  if (!authorId || state.authorProfiles?.[authorId]) {
    return;
  }
  const profile = await api(`/users/${encodeURIComponent(authorId)}/profile${state.auth?.userId ? `?viewerId=${encodeURIComponent(state.auth.userId)}` : ''}`, {}, null);
  if (!profile) {
    return;
  }
  state.authorProfiles = {
    ...(state.authorProfiles || {}),
    [authorId]: cleanUser(profile)
  };
  if (state.view === 'detail' && detailVideo()?.id === video.id) {
    render();
  }
}

function syncVideoEverywhere(videoId, patch) {
  const apply = video => video.id === videoId ? { ...video, ...patch } : video;
  state.videos = state.videos.map(apply);
  state.myWorks = state.myWorks.map(apply);
  state.library = {
    liked: (state.library.liked || []).map(apply),
    collected: (state.library.collected || []).map(apply),
    watchLater: (state.library.watchLater || []).map(apply)
  };
  state.history = (state.history || []).map(apply);
}

function updateActionButtons(videoId) {
  const liked = isVideoLiked(videoId);
  const collected = isVideoCollected(videoId);
  const watchLater = isVideoInWatchLater(videoId);
  const video = allKnownVideos().find(item => item.id === videoId) || currentVideo();
  document.querySelectorAll('[data-action="like"]').forEach(button => {
    button.classList.toggle('is-active', liked);
    if (button.closest('.recommend-actions')) {
      button.innerHTML = `${icon('heart')}<span>${formatNumber(video.likes || 0)}</span>`;
      return;
    }
    if (button.closest('.bili-actions')) {
      button.innerHTML = `${icon('heart')}${liked ? '已点赞' : '点赞'}`;
      return;
    }
    if (button.closest('.detail-actions')) {
      button.innerHTML = `${icon('heart')}${liked ? '已点赞' : '点赞'}`;
    }
  });
  document.querySelectorAll('[data-action="collect"]').forEach(button => {
    button.classList.toggle('is-active', collected);
    if (button.closest('.recommend-actions')) {
      button.innerHTML = `${icon('star')}<span>${collected ? '已收藏' : '收藏'}</span>`;
      return;
    }
    if (button.closest('.bili-actions')) {
      button.innerHTML = `${icon('star')}${collected ? '已收藏' : '收藏'}`;
      return;
    }
    if (button.closest('.detail-actions')) {
      button.innerHTML = `${icon('bookmark')}${collected ? '已收藏' : '收藏'}`;
    }
  });
  document.querySelectorAll('[data-action="later"]').forEach(button => {
    button.classList.toggle('is-active', watchLater);
    if (button.closest('.recommend-actions')) {
      button.innerHTML = `${icon('clock')}<span>${watchLater ? '已加入' : '稍后再看'}</span>`;
      return;
    }
    if (button.closest('.detail-actions')) {
      button.innerHTML = `${icon('clock')}${watchLater ? '已加入稍后再看' : '稍后再看'}`;
    }
  });
}

async function loadComments(videoId) {
  const query = isLoggedIn() ? `?userId=${encodeURIComponent(state.auth.userId)}` : '';
  const comments = await api(`/videos/${videoId}/comments${query}`, {}, []);
  state.commentsByVideo = {
    ...(state.commentsByVideo || {}),
    [videoId]: Array.isArray(comments) ? comments : []
  };
  updateCommentsDom(videoId);
}

function updateCommentsDom(videoId) {
  const container = document.querySelector(`[data-comments-video="${videoId}"]`);
  if (!container) {
    return;
  }
  if (container.classList.contains('recommend-comment-panel')) {
    const video = allKnownVideos().find(item => item.id === videoId) || currentVideo();
    container.outerHTML = renderRecommendCommentsPanel(video);
    bindCommentForms();
    document.querySelector('[data-close-recommend-panel]')?.addEventListener('click', event => {
      event.stopPropagation();
      state.recommendPanel = null;
      render();
    });
    return;
  }
  container.outerHTML = renderComments(videoId);
  bindCommentForms();
}

async function submitComment(event) {
  event.preventDefault();
  if (!isLoggedIn()) {
    state.showLogin = true;
    render();
    return;
  }
  const form = event.currentTarget;
  const videoId = form.dataset.commentForm;
  const input = form.querySelector('[name="content"]');
  const content = input?.value?.trim() || '';
  if (!content) {
    return;
  }
  const button = form.querySelector('button');
  button?.setAttribute('disabled', 'true');
  const comment = await api(`/videos/${videoId}/comments?userId=${encodeURIComponent(state.auth.userId)}`, {
    method: 'POST',
    body: JSON.stringify({ content })
  }, null);
  button?.removeAttribute('disabled');
  if (!comment) {
    showToast('评论发送失败');
    return;
  }
  input.value = '';
  state.commentsByVideo = {
    ...(state.commentsByVideo || {}),
    [videoId]: [comment, ...commentsFor(videoId)]
  };
  updateCommentsDom(videoId);
}

function bindCommentForms() {
  document.querySelectorAll('.comment-form').forEach(form => {
    if (form.dataset.bound === 'true') {
      return;
    }
    form.dataset.bound = 'true';
    form.addEventListener('submit', submitComment);
  });
  document.querySelectorAll('[data-like-comment]').forEach(button => {
    if (button.dataset.bound === 'true') {
      return;
    }
    button.dataset.bound = 'true';
    button.addEventListener('click', event => {
      event.stopPropagation();
      likeComment(button.dataset.likeComment);
    });
  });
}

async function likeComment(commentId) {
  if (!isLoggedIn()) {
    state.showLogin = true;
    render();
    return;
  }
  const result = await api(
    `/videos/comments/${encodeURIComponent(commentId)}/like?userId=${encodeURIComponent(state.auth.userId)}`,
    { method: 'POST' },
    null
  );
  if (!result) {
    showToast(state.lastApiError || '评论点赞失败');
    return;
  }
  const apply = comment => comment.id === commentId
    ? { ...comment, liked: result.liked, likes: Number(result.likes ?? comment.likes ?? 0) }
    : comment;
  state.commentsByVideo = Object.fromEntries(
    Object.entries(state.commentsByVideo || {}).map(([videoId, comments]) => [videoId, (comments || []).map(apply)])
  );
  updateCommentLikeDom(commentId, result);
}

function updateCommentLikeDom(commentId, result) {
  document.querySelectorAll(`[data-like-comment="${CSS.escape(commentId)}"]`).forEach(button => {
    button.classList.toggle('is-active', Boolean(result.liked));
    button.innerHTML = `${icon('heart')}${formatNumber(result.likes || 0)}`;
  });
}

function commentsFor(videoId) {
  return state.commentsByVideo?.[videoId] || [];
}

function renderComments(videoId) {
  const comments = commentsFor(videoId);
  return `
    <section class="detail-comments" data-comments-video="${videoId}">
      <header>
        <h2>评论 ${comments.length ? comments.length : ''}</h2>
        <span>${comments.length ? '按时间倒序' : '来发第一条评论'}</span>
      </header>
      <form class="comment-form" data-comment-form="${videoId}">
        <img src="${state.user.avatar || avatarUrl(state.user.nickname)}" alt="" onerror="this.src='${avatarUrl(state.user.nickname)}'" />
        <input name="content" placeholder="${isLoggedIn() ? '添加评论...' : '登录后发表评论'}" ${isLoggedIn() ? '' : 'disabled'} autocomplete="off" />
        <button ${isLoggedIn() ? '' : 'disabled'}>发送</button>
      </form>
      <div class="comment-list">
        ${comments.length ? comments.map(renderCommentItem).join('') : `
          <div class="comment-empty">${icon('message')}<span>评论会显示在这里</span></div>
        `}
      </div>
    </section>
  `;
}

function renderCommentItem(comment) {
  return `
    <article class="comment-item">
      <img src="${comment.avatar || avatarUrl(comment.user)}" alt="" onerror="this.src='${avatarUrl(comment.user)}'" />
      <div>
        <strong>@${escapeHtml(comment.user || 'nova用户')} <time>${formatCommentTime(comment.createdAt)}</time></strong>
        <p>${escapeHtml(comment.content || '')}</p>
        <button type="button" class="comment-like ${comment.liked ? 'is-active' : ''}" data-like-comment="${comment.id}">
          ${icon('heart')}${formatNumber(comment.likes || 0)}
        </button>
      </div>
    </article>
  `;
}

function formatCommentTime(value) {
  if (!value) {
    return '刚刚';
  }
  const time = new Date(value);
  if (Number.isNaN(time.getTime())) {
    return String(value);
  }
  const diff = Date.now() - time.getTime();
  if (diff < 60_000) {
    return '刚刚';
  }
  if (diff < 3_600_000) {
    return `${Math.floor(diff / 60_000)}分钟前`;
  }
  if (diff < 86_400_000) {
    return `${Math.floor(diff / 3_600_000)}小时前`;
  }
  return time.toLocaleDateString('zh-CN');
}

function render() {
  const body = state.view === 'profile'
    ? renderProfilePage()
    : state.view === 'detail'
      ? renderVideoDetailPage()
      : state.view === 'ai'
        ? renderAiSearchPage()
        : state.view === 'recommend'
          ? renderRecommendPage()
          : renderHomePage();
  app.innerHTML = `
    <main class="app-shell ${state.sidebarCollapsed ? 'is-sidebar-collapsed' : ''} ${state.view === 'profile' ? 'is-profile' : state.view === 'detail' ? 'is-detail' : state.view === 'ai' ? 'is-ai' : state.view === 'recommend' ? 'is-recommend' : 'is-home'}">
      ${renderTopbar()}
      ${renderSidebar()}
      <section class="content-shell ${state.view === 'ai' ? 'ai-content' : state.view === 'recommend' ? 'recommend-content' : ''}">
        ${body}
      </section>
      ${state.activePanel ? renderPanel() : ''}
      ${state.activeChatId ? renderChatModal() : ''}
      ${state.showLogin ? renderLoginModal() : ''}
      ${state.toast ? `<div class="toast">${state.toast}</div>` : ''}
    </main>
  `;
  bindEvents();
  if (state.view === 'ai') {
    requestAnimationFrame(() => {
      const scroller = document.querySelector('[data-ai-chat-scroll]');
      if (scroller) {
        scroller.scrollTop = scroller.scrollHeight;
      }
    });
  }
  if (state.activeChatId) {
    scrollChatToBottom();
  }
  if (state.view === 'recommend' && state.recommendTransition) {
    window.clearTimeout(window.__novaRecommendTransitionTimer);
    window.__novaRecommendTransitionTimer = window.setTimeout(() => {
      state.recommendTransition = null;
    }, RECOMMEND_TRANSITION_MS + 120);
  }
}

function renderSidebar() {
  return `
    <aside class="sidebar">
      <nav class="side-nav">
        ${navGroups.map(group => `
          <div class="nav-group">
            ${group.map(([id, label, iconName]) => renderNavButton(id, label, iconName)).join('')}
          </div>
        `).join('')}
      </nav>
      <div class="download-card">
        <strong>nova 精选</strong>
        <span>手机随时看更方便</span>
        <button data-soft-action="下载 APP">下载 APP</button>
      </div>
      <div class="side-tools">
        <button title="设置" data-soft-action="设置">${icon('home')}</button>
        <button title="帮助" data-soft-action="帮助">${icon('message')}</button>
        <button title="反馈" data-soft-action="反馈">${icon('bell')}</button>
      </div>
    </aside>
  `;
}

function renderNavButton(id, label, iconName) {
  const active = (id === 'profile' && state.view === 'profile')
    || (id === 'home' && state.view === 'home' && !state.activePanel)
    || (id === 'ai' && state.view === 'ai')
    || (id === 'recommend' && state.view === 'recommend' && state.recommendScene !== 'follow')
    || (id === 'follow' && state.view === 'recommend' && state.recommendScene === 'follow')
    || (id === 'recommend' && state.view === 'detail' && state.detailReturnView === 'recommend')
    || state.activePanel === id;
  return `
    <button class="nav-button ${active ? 'is-active' : ''}" data-nav="${id}" title="${label}">
      ${icon(iconName)}
      <span>${label}</span>
      ${id === 'follow' ? '<i></i>' : ''}
    </button>
  `;
}

function renderTopbar() {
  const unreadCount = notificationCount();
  return `
    <header class="topbar">
      <div class="topbar-brand">
        <button class="sidebar-toggle" data-toggle-sidebar title="${state.sidebarCollapsed ? '展开导航' : '收起导航'}">${icon('menu')}</button>
        <button class="brand" data-go-home title="回到首页">
          <img class="brand-logo" src="/src/nova-logo.svg" alt="" />
          <strong>nova</strong>
        </button>
      </div>
      <div class="top-search">
        <form class="search-box">
          <input name="keyword" value="${escapeAttr(state.searchKeyword)}" placeholder="搜索" autocomplete="off" />
          <button class="search-submit" type="submit" title="搜索">${icon('search')}</button>
        </form>
        <button class="search-voice-button ${state.voiceSearching ? 'is-listening' : ''}" type="button" data-voice-search title="语音搜索">${icon('mic')}</button>
      </div>
      <div class="top-actions">
        <div class="notification-wrap ${state.notificationOpen ? 'is-open' : ''}">
          <button class="notification-button" title="通知" data-toggle-notifications>
            ${icon('bell')}${unreadCount > 0 ? `<span class="notification-badge">${unreadCount}</span>` : ''}
          </button>
          ${renderNotificationPanel()}
        </div>
        <button title="投稿" data-nav="upload">${icon('plus')}</button>
        ${isLoggedIn() ? `
          <div class="avatar-menu-wrap">
            <button class="avatar-button" data-avatar-trigger title="打开账号菜单">
              <img src="${state.user.avatar}" alt="个人头像" onerror="this.src='${avatarUrl(state.user.nickname)}'" />
            </button>
            ${renderAvatarMenu()}
          </div>
        ` : '<button class="login-button" data-open-login>登录</button>'}
      </div>
    </header>
  `;
}

function notificationItems() {
  const readSet = new Set(state.readNotifications || []);
  const source = uniqueVideos([
    ...(state.myWorks || []),
    ...(state.videos || []),
    ...fallbackVideos
  ]).filter(video => video.author !== state.user.nickname);
  return source.slice(0, 5).map((video, index) => ({
    id: video.id,
    type: 'follow',
    title: `${video.author} 发布了新作品`,
    text: video.title,
    time: index === 0 ? '刚刚' : `${index + 1}小时前`,
    avatar: video.authorAvatar || avatarUrl(video.author),
    cover: video.coverUrl || PLACEHOLDER_COVER,
    unread: !readSet.has(video.id)
  }));
}

function directMessages() {
  return state.directMessages || [];
}

function notificationCount() {
  const followUnread = notificationItems().filter(item => item.unread).length;
  const messageUnread = directMessages().filter(message => message.unread).length;
  return Math.min(99, followUnread + messageUnread);
}

function markNotificationRead(id) {
  if (!id) {
    return;
  }
  const next = Array.from(new Set([...(state.readNotifications || []), id])).slice(-200);
  state.readNotifications = next;
  writeJson(notificationReadStorageKey(), next);
}

function formatMessageTime(value) {
  if (!value) {
    return '刚刚';
  }
  const time = new Date(value);
  if (Number.isNaN(time.getTime())) {
    return String(value);
  }
  const diff = Date.now() - time.getTime();
  if (diff < 60_000) {
    return '刚刚';
  }
  if (diff < 3_600_000) {
    return `${Math.floor(diff / 60_000)}分钟前`;
  }
  if (diff < 86_400_000) {
    return `${Math.floor(diff / 3_600_000)}小时前`;
  }
  return time.toLocaleDateString('zh-CN');
}

function renderNotificationPanel() {
  const notifications = notificationItems();
  const messages = directMessages();
  const showFollow = state.notificationTab === 'all' || state.notificationTab === 'follow';
  const showMessages = state.notificationTab === 'all' || state.notificationTab === 'messages';
  return `
    <section class="notification-panel">
      <header>
        <div>
          <strong>消息中心</strong>
          <span>${notificationCount()} 条动态</span>
        </div>
        <button type="button" data-soft-action="通知设置" title="通知设置">${icon('settings')}</button>
      </header>
      <nav class="notification-tabs" aria-label="消息分类">
        <button class="${state.notificationTab === 'all' ? 'is-active' : ''}" type="button" data-notification-tab="all">全部</button>
        <button class="${state.notificationTab === 'messages' ? 'is-active' : ''}" type="button" data-notification-tab="messages">私信</button>
        <button class="${state.notificationTab === 'follow' ? 'is-active' : ''}" type="button" data-notification-tab="follow">关注</button>
      </nav>
      <div class="notification-body">
        ${showFollow ? `
        <div class="notification-group">
          <div class="notification-group-title">
            <span>关注更新</span>
            <small>${notifications.length ? `${notifications.length} 条新作品` : '暂无更新'}</small>
          </div>
          ${notifications.length ? notifications.map(item => `
            <button class="notification-item ${item.unread ? 'is-unread' : ''}" data-select-video="${item.id}" data-notification-read="${item.id}">
              <img class="notification-avatar" src="${item.avatar}" alt="" onerror="this.src='${avatarUrl(item.title)}'" />
              <span>
                <b>${item.title}</b>
                <em>${item.text}</em>
                <small>${item.time}</small>
              </span>
              <img class="notification-cover" src="${item.cover}" alt="" />
            </button>
          `).join('') : `
            <div class="notification-empty">
              ${icon('bell')}
              <b>你的通知将出现在这里</b>
              <span>关注喜欢的创作者，即可在他们更新时收到通知。</span>
            </div>
          `}
        </div>
        ` : ''}

        ${showMessages ? `
        <div class="notification-group">
          <div class="notification-group-title">
            <span>私信</span>
            <small>${messages.length ? '最近会话' : '暂无会话'}</small>
          </div>
          ${messages.length ? messages.map(message => `
            <button class="notification-item is-message ${message.unread ? 'is-unread' : ''}" data-open-chat="${message.id}">
              <img class="notification-avatar" src="${message.avatar}" alt="" />
              <span>
                <b>${message.name}</b>
                <em>${message.text}</em>
              </span>
              <small>${formatMessageTime(message.updatedAt || message.time)}</small>
              ${icon('message')}
            </button>
          `).join('') : `
            <div class="notification-empty is-compact">
              ${icon('message')}
              <b>暂无私信</b>
              <span>进入创作者主页即可发起对话。</span>
            </div>
          `}
        </div>
        ` : ''}
      </div>
    </section>
  `;
}

function renderChatModal() {
  const user = state.activeChatUser || directMessages().find(message => message.id === state.activeChatId) || {};
  const messages = state.activeChatMessages || [];
  const title = user.name || user.nickname || '私信';
  return `
    <div class="chat-backdrop" data-close-chat>
      <section class="chat-modal" role="dialog" aria-modal="true" aria-label="私信" data-chat-modal>
        <header>
          <button type="button" class="panel-close" data-close-chat title="关闭">${icon('x')}</button>
          <img src="${user.avatar || avatarUrl(title)}" alt="" />
          <span>
            <strong>${escapeHtml(title)}</strong>
            <small>${state.chatLoading ? '收取消息中...' : '手机在线'}</small>
          </span>
        </header>
        <div class="chat-messages" data-chat-scroll>
          ${messages.length ? messages.map(message => `
            <article class="chat-message ${message.mine ? 'is-mine' : ''}">
              <div>
                <p>${escapeHtml(message.content)}</p>
                <time>${formatMessageTime(message.createdAt)}</time>
              </div>
            </article>
          `).join('') : `
            <div class="chat-empty">
              ${icon('message')}
              <b>还没有消息</b>
              <span>打个招呼，开始聊天吧。</span>
            </div>
          `}
        </div>
        <form class="chat-form" data-chat-form>
          <input name="content" placeholder="输入消息..." autocomplete="off" ${state.chatLoading ? 'disabled' : ''} />
          <button ${state.chatLoading ? 'disabled' : ''}>发送</button>
        </form>
      </section>
    </div>
  `;
}

function renderAvatarMenu() {
  if (state.avatarMenuView === 'history') {
    return renderHistoryMenu();
  }
  const accountName = state.user.douyinId || state.user.account || state.auth?.account || state.user.id || 'nova 用户';
  const likedCount = formatNumber(state.library.liked?.length || 0);
  const collectedCount = formatNumber(state.library.collected?.length || 0);
  const watchLaterCount = formatNumber(state.library.watchLater?.length || 0);
  const worksCount = formatNumber(state.myWorks?.length || 0);
  const historyCount = state.history.length ? `${state.history.length}条` : '暂无';
  return `
    <div class="avatar-menu nova-account-menu">
      <div class="avatar-menu-head">
        <img src="${state.user.avatar}" alt="" onerror="this.src='${avatarUrl(state.user.nickname)}'" />
        <div>
          <strong>${state.user.nickname}</strong>
          <span>nova号：${accountName}</span>
        </div>
      </div>

      <div class="avatar-menu-section">
        <button class="avatar-menu-row" data-menu-profile-tab="works">${icon('user')}<span>我的主页</span>${icon('chevron')}</button>
        <button class="avatar-menu-row" data-soft-action="切换账号">${icon('users')}<span>切换账号</span>${icon('chevron')}</button>
        <button class="avatar-menu-row" data-logout>${icon('logOut')}<span>退出账号</span></button>
      </div>

      <div class="avatar-menu-section">
        <button class="avatar-menu-row" data-nav="upload">${icon('upload')}<span>发布作品</span><b>${worksCount}个作品</b></button>
        <button class="avatar-menu-row" data-soft-action="创作者中心">${icon('sparkles')}<span>创作者中心</span>${icon('chevron')}</button>
        <button class="avatar-menu-row" data-soft-action="数据中心">${icon('grid')}<span>作品数据</span>${icon('chevron')}</button>
      </div>

      <div class="avatar-menu-section">
        <button class="avatar-menu-row" data-menu-profile-tab="liked">${icon('heart')}<span>我的喜欢</span><b>${likedCount}</b></button>
        <button class="avatar-menu-row" data-menu-profile-tab="collected">${icon('bookmark')}<span>我的收藏</span><b>${collectedCount}</b></button>
        <button class="avatar-menu-row" data-open-history>${icon('history')}<span>观看历史</span><b>${historyCount}</b></button>
        <button class="avatar-menu-row" data-menu-profile-tab="later">${icon('play')}<span>稍后再看</span><b>${watchLaterCount}</b></button>
      </div>

      <div class="avatar-menu-section">
        <button class="avatar-menu-row" data-soft-action="外观">${icon('sparkles')}<span>外观：跟随系统</span>${icon('chevron')}</button>
        <button class="avatar-menu-row" data-soft-action="显示语言">${icon('languages')}<span>显示语言：中文</span>${icon('chevron')}</button>
        <button class="avatar-menu-row" data-soft-action="隐私模式">${icon('lock')}<span>隐私模式：关闭</span>${icon('chevron')}</button>
        <button class="avatar-menu-row" data-soft-action="设置">${icon('code')}<span>设置</span></button>
        <button class="avatar-menu-row" data-soft-action="帮助与反馈">${icon('message')}<span>帮助与反馈</span></button>
      </div>
    </div>
  `;
}

function previewList(primary, fallback) {
  const source = Array.isArray(primary) && primary.length ? primary : fallback;
  return source.filter((video, index, list) => list.findIndex(item => item.id === video.id) === index).slice(0, 3);
}

function renderAvatarPreviewList(videos) {
  return `
    <div class="avatar-preview-list">
      ${videos.map(video => `
        <button type="button" class="avatar-preview" data-select-video="${video.id}">
          ${renderAvatarPreviewMedia(video)}
          <em>${video.title}</em>
        </button>
      `).join('')}
    </div>
  `;
}

function renderAvatarPreviewMedia(video) {
  const poster = video.coverUrl || '';
  return `
    <span class="avatar-preview-media">
      ${poster ? `<img src="${escapeAttr(poster)}" alt="" loading="lazy" onerror="this.remove()" />` : ''}
      <video src="${video.videoUrl}" muted loop playsinline preload="metadata"></video>
    </span>
  `;
}

function renderHistoryMenu() {
  const history = state.history || [];
  return `
    <div class="avatar-menu avatar-history-menu">
      <div class="avatar-history-head">
        <button data-close-history title="返回">${icon('chevron')}</button>
        <div>
          <strong>观看历史</strong>
          <span>${history.length ? `已记录 ${history.length} 个视频` : '点击过的视频会出现在这里'}</span>
        </div>
        ${history.length ? '<button data-clear-history>清空</button>' : '<span></span>'}
      </div>
      <div class="history-list">
        ${history.length ? history.map(video => `
          <article class="history-item">
            <button class="history-open" data-select-video="${video.id}">
              ${renderVideoMedia(video)}
              <span>${video.title}</span>
              <small>@${video.author} · ${video.watchedAt || '刚刚看过'}</small>
            </button>
            <button class="history-delete" data-delete-history="${video.id}" title="删除记录">${icon('x')}</button>
          </article>
        `).join('') : `
          <div class="history-empty">
            ${icon('history')}
            <strong>暂无观看历史</strong>
            <span>去首页点开视频后，这里会自动记录。</span>
          </div>
        `}
      </div>
      <div class="avatar-menu-footer">
        <button class="logout-button" data-logout>${icon('logOut')}退出登录</button>
        <label class="keep-login">保存登录信息 <input type="checkbox" checked /></label>
      </div>
    </div>
  `;
}

function renderHomePage() {
  const videos = fillCategorySlots(filteredVideos(), 15);
  const selected = currentVideo();
  const featured = videos.some(video => video.id === selected.id) ? selected : videos[0];
  const remainingVideos = videos.filter(video => video.id !== featured?.id);
  const hot = remainingVideos.slice(0, 2);
  const bottomVideos = remainingVideos.slice(2, 14);
  return `
    <section class="home-page">
      <div class="category-row">
        ${categories.map(category => `
          <button class="${state.activeCategory === category ? 'is-active' : ''}" data-category="${category}">${category}</button>
        `).join('')}
      </div>

      <section class="feed-layout">
        <div class="feature-column">
          <article class="featured-video ${featured.placeholder ? 'video-placeholder' : ''}" ${featured.placeholder ? '' : `data-select-video="${featured.id}"`}>
            ${renderVideoMedia(featured, 'featured')}
            <div class="featured-copy">
              <div class="author-line">
                <img src="${featured.authorAvatar}" alt="" onerror="this.src='${avatarUrl(featured.author)}'" />
                <span>@${featured.author}</span>
                <small>${featured.live ? '正在直播' : (featured.createdAt || featured.category || '')}</small>
              </div>
              <h1>${featured.title}</h1>
              <p>${featured.reason} #${featured.tags.join(' #')}</p>
            </div>
            <div class="video-actions">
              <button data-action="like" title="点赞">${icon('heart')}<span>${formatNumber(featured.likes)}</span></button>
              <button data-action="collect" title="收藏">${icon('bookmark')}<span>${featured.collected ? '已收藏' : '收藏'}</span></button>
              <button data-action="share" title="分享">${icon('share')}<span>${formatNumber(featured.shares)}</span></button>
            </div>
          </article>
        </div>

        <aside class="side-feed">
          ${hot.map(video => renderSideVideo(video)).join('')}
        </aside>
      </section>

      <section class="home-bottom-grid">
        ${bottomVideos.map(video => renderFeatureBelowVideo(video)).join('')}
      </section>
    </section>
  `;
}

function renderRecommendPage() {
  const videos = filteredVideos();
  if (state.recommendScene === 'follow' && state.followFeedEnded) {
    return `
      <section class="recommend-page recommend-empty-page">
        <div class="history-empty">
          ${icon('users')}
          <strong>没有更多关注视频了</strong>
          <span>你关注的公开视频已经看完了。</span>
          <button type="button" data-follow-restart>重新查看</button>
        </div>
      </section>
    `;
  }
  const selected = currentVideo();
  const video = state.recommendScene === 'follow'
    ? (videos.find(item => item.id === selected?.id) || videos[0])
    : (videos.find(item => item.id === selected?.id) || videos[0] || selected);
  if (!video) {
    return `
      <section class="recommend-page recommend-empty-page">
        <div class="history-empty">
          ${icon('users')}
          <strong>${state.recommendScene === 'follow' ? '暂无关注视频' : '暂无推荐视频'}</strong>
          <span>${state.recommendScene === 'follow' ? '关注博主后，他们的公开视频会出现在这里。' : '稍后再来看看。'}</span>
        </div>
      </section>
    `;
  }
  const liked = isVideoLiked(video.id);
  const collected = isVideoCollected(video.id);
  const commentsOpen = state.recommendPanel === 'comments';
  const videoPosterAttr = video.coverUrl ? ` poster="${escapeAttr(video.coverUrl)}"` : '';
  const transition = state.recommendTransition?.toId === video.id ? state.recommendTransition : null;
  const transitionClass = transition
    ? `is-transitioning ${transition.direction > 0 ? 'is-next' : 'is-prev'}`
    : '';
  return `
    <section class="recommend-page ${transitionClass}" data-recommend-page>
      <article class="recommend-player ${commentsOpen ? 'has-panel' : ''} ${transition ? 'is-entering' : ''} ${transition?.direction > 0 ? 'is-next' : transition ? 'is-prev' : ''}">
        <video src="${video.videoUrl}"${videoPosterAttr} autoplay ${state.recommendScene === 'follow' ? '' : 'loop'} playsinline preload="auto" data-video-id="${video.id}" data-count-view="true"></video>
        ${transition?.from ? renderRecommendTransitionGhost(transition.from) : ''}
        <div class="recommend-shade"></div>

        <div class="recommend-copy">
          <div class="recommend-author">@${video.author}</div>
          <h1>${video.title}</h1>
          <p>${video.reason || '正在推荐给你'}</p>
          <div class="recommend-tags">
            ${(video.tags || []).map(tag => `<span>#${tag}</span>`).join('')}
          </div>
          <button class="recommend-search" data-soft-action="相关搜索">${icon('search')} 相关搜索：${video.category || 'nova 推荐'} ${icon('chevron')}</button>
        </div>

        <div class="recommend-actions">
          <button type="button" class="recommend-avatar" data-open-detail="${video.id}" title="查看作者">
            <img src="${video.authorAvatar || avatarUrl(video.author)}" alt="" onerror="this.src='${avatarUrl(video.author)}'" />
            <i>+</i>
          </button>
          <button class="${liked ? 'is-active' : ''}" data-action="like" title="点赞">${icon('heart')}<span>${formatNumber(video.likes || 0)}</span></button>
          <button type="button" data-open-comments="${video.id}" title="评论">${icon('message')}<span>${formatNumber(commentsFor(video.id).length || video.comments || 0)}</span></button>
          <button class="${collected ? 'is-active' : ''}" data-action="collect" title="收藏">${icon('star')}<span>${collected ? '已收藏' : '收藏'}</span></button>
          <button class="${isVideoInWatchLater(video.id) ? 'is-active' : ''}" data-action="later" title="稍后再看">${icon('clock')}<span>${isVideoInWatchLater(video.id) ? '已加入' : '稍后再看'}</span></button>
          <button data-action="share" title="分享">${icon('share')}<span>${formatNumber(video.shares || 0)}</span></button>
        </div>
        <div class="recommend-bottom-bar">
          <button type="button" data-recommend-play title="播放/暂停">${icon('play')}</button>
          <span data-recommend-time>00:00 / ${video.duration || '00:00'}</span>
          <input class="recommend-progress" type="range" min="0" max="1000" value="0" data-recommend-progress aria-label="播放进度" />
          <button type="button" class="is-active" data-recommend-toggle="danmaku">弹</button>
          <button type="button" class="is-active" data-recommend-toggle="autoplay">连播</button>
          <button type="button" data-recommend-toggle="clear">清屏</button>
          <button type="button" data-recommend-toggle="smart">智能</button>
          <button type="button" data-recommend-speed>倍速</button>
          <button type="button" data-recommend-toggle="settings">${icon('settings')}</button>
          <button type="button" data-recommend-mute>${icon('mic')}</button>
          <button type="button" data-recommend-fullscreen>${icon('grid')}</button>
        </div>
        ${commentsOpen ? renderRecommendCommentsPanel(video) : ''}
      </article>
    </section>
  `;
}

function renderRecommendTransitionGhost(video) {
  const liked = isVideoLiked(video.id);
  const collected = isVideoCollected(video.id);
  const media = video.coverUrl
    ? `<img src="${escapeAttr(video.coverUrl)}" alt="" />`
    : `<video src="${escapeAttr(videoPreviewUrl(video.videoUrl || DEMO_VIDEO_URL))}" muted playsinline preload="auto"></video>`;
  return `
    <div class="recommend-transition-ghost" aria-hidden="true">
      ${media}
      <div class="recommend-shade"></div>
      <div class="recommend-copy recommend-ghost-copy">
        <div class="recommend-author">@${escapeHtml(video.author || 'nova')}</div>
        <h1>${escapeHtml(video.title || '正在播放')}</h1>
        <p>${escapeHtml(video.reason || '正在推荐给你')}</p>
        <div class="recommend-tags">
          ${(video.tags || []).map(tag => `<span>#${escapeHtml(tag)}</span>`).join('')}
        </div>
      </div>
      <div class="recommend-actions recommend-ghost-actions">
        <button type="button" class="recommend-avatar" tabindex="-1">
          <img src="${escapeAttr(video.authorAvatar || avatarUrl(video.author))}" alt="" />
          <i>+</i>
        </button>
        <button type="button" class="${liked ? 'is-active' : ''}" tabindex="-1">${icon('heart')}<span>${formatNumber(video.likes || 0)}</span></button>
        <button type="button" tabindex="-1">${icon('message')}<span>${formatNumber(commentsFor(video.id).length || video.comments || 0)}</span></button>
        <button type="button" class="${collected ? 'is-active' : ''}" tabindex="-1">${icon('star')}<span>${collected ? '已收藏' : '收藏'}</span></button>
        <button type="button" tabindex="-1">${icon('share')}<span>${formatNumber(video.shares || 0)}</span></button>
      </div>
    </div>
  `;
}

function renderRecommendCommentsPanel(video) {
  const comments = commentsFor(video.id);
  return `
    <aside class="recommend-comment-panel" data-comments-video="${video.id}">
      <header>
        <nav>
          <button type="button" data-soft-action="详情">详情</button>
          <button type="button" data-soft-action="TA的作品">TA的作品</button>
          <button type="button" class="is-active">评论</button>
          <button type="button" data-soft-action="问AI">问AI</button>
          <button type="button" data-soft-action="相关推荐">相关推荐</button>
        </nav>
        <button type="button" data-close-recommend-panel title="关闭">${icon('x')}</button>
      </header>
      <div class="recommend-comment-list">
        ${comments.length ? comments.map(renderCommentItem).join('') : `
          <div class="recommend-comment-empty">${icon('message')}<span>还没有评论，来发第一条</span></div>
        `}
      </div>
      <form class="comment-form recommend-comment-form" data-comment-form="${video.id}">
        <img src="${state.user.avatar || avatarUrl(state.user.nickname)}" alt="" onerror="this.src='${avatarUrl(state.user.nickname)}'" />
        <input name="content" placeholder="${isLoggedIn() ? '发表友善的评论...' : '登录后发表评论'}" ${isLoggedIn() ? '' : 'disabled'} autocomplete="off" />
        <button ${isLoggedIn() ? '' : 'disabled'}>发送</button>
      </form>
    </aside>
  `;
}

function renderFeatureBelowVideo(video) {
  if (video.placeholder) {
    return `
      <article class="feature-below-video video-placeholder">
        ${renderVideoMedia(video)}
        <span>${video.title}</span>
        <small>${video.reason}</small>
      </article>
    `;
  }
  return `
    <button class="feature-below-video" data-select-video="${video.id}">
      ${renderVideoMedia(video)}
      <span>${video.title}</span>
      <small>@${video.author} · ${formatNumber(video.views)}播放</small>
    </button>
  `;
}

function renderVideoMedia(video, mode = 'card') {
  if (video.placeholder) {
    return `
      <div class="media-frame ${mode === 'featured' ? 'is-featured' : ''} is-placeholder-media">
        ${icon('upload')}
        <span>等待发布</span>
      </div>
    `;
  }
  const poster = video.coverUrl || '';
  const hasPoster = Boolean(video.coverUrl);
  const posterImage = mode === 'featured' || !hasPoster ? '' : `<img class="media-poster" src="${escapeAttr(poster)}" alt="" loading="lazy" onerror="this.remove()" />`;
  const posterAttr = mode === 'featured' && hasPoster ? ` poster="${escapeAttr(poster)}"` : '';
  const preload = hasPoster ? 'metadata' : 'auto';
  const src = hasPoster ? video.videoUrl : videoPreviewUrl(video.videoUrl);
  return `
    <div class="media-frame ${mode === 'featured' ? 'is-featured' : ''} ${hasPoster ? '' : 'has-video-preview'}">
      ${posterImage}
      <video src="${src}"${posterAttr} muted loop playsinline preload="${preload}" data-video-id="${video.id}"></video>
      ${video.live ? '<span class="live-badge">LIVE</span>' : ''}
      <span class="duration">${video.duration || '03:00'}</span>
      ${mode !== 'featured' ? `<span class="play-count" data-view-count="${escapeAttr(video.id)}">${icon('play')}${formatNumber(video.views)}</span>` : ''}
    </div>
  `;
}

function renderSideVideo(video) {
  if (video.placeholder) {
    return `
      <article class="side-video video-placeholder">
        ${renderVideoMedia(video)}
        <span>${video.title}</span>
        <small>${video.reason}</small>
      </article>
    `;
  }
  return `
    <button class="side-video" data-select-video="${video.id}">
      ${renderVideoMedia(video)}
      <span>${video.title}</span>
      <small>@${video.author} · ${formatNumber(video.likes)}赞</small>
    </button>
  `;
}

function renderVideoCard(video) {
  return `
    <article class="video-card" data-select-video="${video.id}">
      ${renderVideoMedia(video)}
      <h3>${video.title}</h3>
      <p>@${video.author} · ${video.category}</p>
    </article>
  `;
}

function renderVideoDetailPage() {
  const video = detailVideo();
  loadAuthorProfileForVideo(video);
  const authorBio = authorBioForVideo(video);
  const related = allKnownVideos().filter(item => item.id !== video.id).slice(0, 8);
  const liked = isVideoLiked(video.id);
  const collected = isVideoCollected(video.id);
  const authorFollowed = Boolean(video.followed);
  const commentCount = commentsFor(video.id).length || video.comments || 0;
  const publishTime = video.createdAt || '';
  const onlineCount = Math.max(1, Math.round((Number(video.views) || 0) / 320000));
  return `
    <section class="detail-page bili-detail-page">
      <section class="detail-layout bili-detail-layout">
        <main class="bili-main">
          <header class="bili-video-head">
            <h1>${video.title}</h1>
            <div class="bili-video-meta">
              <span data-view-count="${escapeAttr(video.id)}">${icon('play')}${formatNumber(video.views || 0)}</span>
              <span>${icon('message')}${formatNumber(commentCount)}</span>
              ${publishTime ? `<span>${escapeHtml(publishTime)}</span>` : ''}
            </div>
          </header>

          <article class="detail-player bili-player-card">
            <video src="${video.videoUrl}" poster="${video.coverUrl || PLACEHOLDER_COVER}" controls autoplay playsinline data-video-id="${video.id}" data-count-view="true"></video>
            ${video.visibility === 'private' ? '<span class="private-badge">私密</span>' : ''}
          </article>

          <div class="bili-danmaku-bar">
            <span>${onlineCount}人正在看，已装填 ${formatNumber(commentCount)} 条弹幕</span>
            <div class="bili-danmaku-input">
              ${icon('message')}
              <input placeholder="发个友善的弹幕见证当下" autocomplete="off" />
              <button type="button" data-soft-action="发送弹幕">发送</button>
            </div>
          </div>

          <div class="detail-actions bili-actions">
            <button class="${liked ? 'is-active' : ''}" data-action="like">${icon('heart')}${liked ? '已点赞' : '点赞'}</button>
            <button class="${collected ? 'is-active' : ''}" data-action="collect">${icon('star')}${collected ? '已收藏' : '收藏'}</button>
            <button class="${isVideoInWatchLater(video.id) ? 'is-active' : ''}" data-action="later">${icon('clock')}${isVideoInWatchLater(video.id) ? '已加入稍后再看' : '稍后再看'}</button>
            <button data-action="share">${icon('share')}分享</button>
            <button type="button" data-soft-action="稿件举报">${icon('settings')}稿件举报</button>
            <button type="button" data-soft-action="记笔记">${icon('fileText')}记笔记</button>
          </div>

          ${renderVideoSummary(video)}

          ${renderComments(video.id)}
        </main>

        <aside class="bili-sidebar">
          <section class="bili-author-card">
            <button type="button" class="bili-author-link" data-open-author-profile="${video.authorId || ''}" data-author-video="${video.id}" title="进入博主主页">
              <img src="${video.authorAvatar || avatarUrl(video.author)}" alt="" onerror="this.src='${avatarUrl(video.author)}'" />
              <span>
                <strong>${video.author}</strong>
                ${authorBio ? `<em>${escapeHtml(authorBio)}</em>` : ''}
              </span>
            </button>
            <div>
              <div class="bili-author-actions">
                <button type="button" data-message-user="${video.authorId || ''}" data-message-name="${escapeAttr(video.author)}" data-message-avatar="${escapeAttr(video.authorAvatar || avatarUrl(video.author))}">${icon('message')}发消息</button>
                <button type="button" class="${authorFollowed ? 'is-following' : ''}" data-follow-user="${video.authorId || ''}">${icon(authorFollowed ? 'friend' : 'plus')}${authorFollowed ? '已关注' : '关注'}</button>
              </div>
            </div>
          </section>

          <section class="bili-panel-title">
            <strong>弹幕列表</strong>
            <button type="button" title="弹幕设置">${icon('settings')}</button>
            <button type="button" title="展开">${icon('chevron')}</button>
          </section>

          <section class="detail-related bili-related">
            <header>
              <h2>接下来播放</h2>
              <label>自动连播 <input type="checkbox" checked /></label>
            </header>
            <div class="bili-related-list">
              ${related.map(item => `
                <button class="detail-related-item" data-select-video="${item.id}">
                  ${renderVideoMedia(item, 'related')}
                  <span>${item.title}</span>
                  <small>@${item.author} · ${formatNumber(item.views)}播放</small>
                </button>
              `).join('')}
            </div>
          </section>
        </aside>
      </section>
    </section>
  `;
}

function renderAiMessage(message) {
  const isUser = message.role === 'user';
  return `
    <article class="ai-message ${isUser ? 'is-user' : 'is-assistant'}">
      ${isUser ? `
        <img class="ai-avatar ai-user-avatar" src="${state.user.avatar || avatarUrl(state.user.nickname)}" alt="" onerror="this.src='${avatarUrl(state.user.nickname)}'" />
      ` : '<div class="ai-avatar">N</div>'}
      <div class="ai-bubble">
        <div class="ai-markdown">${renderMarkdown(normalizeAiContent(message.content))}</div>
        ${message.createdAt ? `<time class="ai-time">${formatMessageTime(message.createdAt)}</time>` : ''}
      </div>
    </article>
  `;
}

function renderAiSearchPage() {
  const hasQuestion = Boolean(state.aiQuestion.trim());
  const messages = normalizedAiMessages(state.aiMessages?.length ? state.aiMessages : defaultAiMessages());
  const suggestions = [
    '帮我总结今天推荐流里的内容偏好',
    '推荐几条适合我的视频',
    '解释一下这个系统的推荐日志怎么产生',
    '根据点赞和收藏分析我的兴趣',
    '帮我写一个短视频标题',
    '我想了解实时推荐链路'
  ];
  return `
    <section class="ai-search-page">
      <header class="ai-chat-header">
        <button class="ai-back-button" data-go-home title="返回首页">${icon('arrowLeft')}</button>
        <div>
          <h1>noval 对话</h1>
          <span>${state.aiLoading ? '正在回复' : '可以继续追问推荐、视频、日志和创作问题'}</span>
        </div>
        <button class="ai-clear-button" data-ai-clear title="清空对话">${icon('trash')}</button>
      </header>

      <div class="ai-chat-shell">
        <div class="ai-chat-scroll" data-ai-chat-scroll>
          ${messages.map(renderAiMessage).join('')}
          ${state.aiLoading ? `
            <article class="ai-message is-assistant">
              <div class="ai-avatar">N</div>
              <div class="ai-bubble is-loading">
                <p>正在思考...</p>
                <time class="ai-time">刚刚</time>
              </div>
            </article>
          ` : ''}
        </div>
      </div>

      <form class="ai-search-form">
        <div class="ai-suggestions">
          ${suggestions.map(text => `<button type="button" data-ai-suggestion="${escapeAttr(text)}">${text}</button>`).join('')}
        </div>
        <div class="ai-input-row">
          <textarea name="question" rows="2" placeholder="输入消息，按发送继续对话" ${state.aiLoading ? 'disabled' : ''}>${escapeHtml(state.aiQuestion)}</textarea>
          <button class="ai-submit ${hasQuestion ? 'can-send' : ''}" title="发送" ${state.aiLoading ? 'disabled' : ''}>${state.aiLoading ? icon('ai') : icon('arrowUp')}</button>
        </div>
      </form>
    </section>
  `;
}

function renderProfilePage() {
  const ownProfile = isOwnProfile();
  const profileUser = visibleProfileUser();
  const sourceWorks = visibleProfileWorks();
  const publicWorks = sourceWorks.filter(video => video.visibility !== 'private');
  const privateWorks = sourceWorks.filter(video => video.visibility === 'private');
  const historyCount = state.history?.length || 0;
  const watchLaterCount = state.library.watchLater?.length || 0;
  const videos = profileVideos();
  const showingWorks = state.profileTab === 'works';
  const showingPrivateWorks = showingWorks && state.profileWorkFilter === 'private';
  const emptyText = state.profileTab === 'liked'
    ? '还没有喜欢的视频，去首页点个赞试试。'
    : state.profileTab === 'collected'
      ? '还没有收藏的视频，遇到想反复看的内容就收藏起来。'
      : sourceWorks.length && !publicWorks.length ? '暂无公开作品' : sourceWorks.length ? '暂时没有更多了' : (ownProfile ? '上传视频后，会优先展示在这里。' : '这个博主还没有公开作品。');
  const profileMeta = [
    isSetValue(profileUser.age) ? `<b>${profileUser.age}</b>` : '',
    isSetValue(profileUser.location) ? `<b>${profileUser.location}</b>` : ''
  ].filter(Boolean).join('');
  const profileTags = Array.isArray(profileUser.tags) ? profileUser.tags.filter(Boolean) : [];
  return `
    <section class="profile-page">
      <div class="profile-hero">
        <div class="profile-head">
          ${ownProfile ? `
          <label class="profile-avatar-uploader" title="上传头像">
            <img class="profile-avatar" src="${profileUser.avatar}" alt="头像" onerror="this.src='${avatarUrl(profileUser.nickname)}'" />
            <span>${icon('camera')}换头像</span>
            <input type="file" accept="image/*" data-avatar-file />
          </label>
          ` : `
          <div class="profile-avatar-uploader is-readonly">
            <img class="profile-avatar" src="${profileUser.avatar}" alt="头像" onerror="this.src='${avatarUrl(profileUser.nickname)}'" />
          </div>
          `}
          <div>
            <h1><span>${profileUser.nickname}</span><em>${profileUser.account || profileUser.douyinId || ''}</em></h1>
            <div class="profile-stats">
              <span>关注 ${formatNumber(profileUser.following)}</span>
              <span>粉丝 ${formatNumber(profileUser.followers)}</span>
              <span>获赞 ${formatNumber(profileUser.likes)}</span>
            </div>
            <p class="profile-meta">nova号：${profileUser.douyinId || profileUser.account || '未填写'}${profileMeta}</p>
            <p>${profileUser.bio}</p>
            ${profileTags.length ? `<div class="profile-interest-tags">${profileTags.map(tag => `<span>${escapeHtml(tag)}</span>`).join('')}</div>` : ''}
            <div class="profile-action-row">
              ${ownProfile
                ? `<button class="edit-profile-button" data-edit-profile>${icon('user')}编辑资料</button>`
                : `<button class="edit-profile-button ${profileUser.followed ? 'is-following' : ''}" data-follow-user="${profileUser.id || profileUser.userId}">${icon(profileUser.followed ? 'friend' : 'plus')}${profileUser.followed ? '已关注' : '关注'}</button><button type="button" data-message-user="${profileUser.id || profileUser.userId}" data-message-name="${escapeAttr(profileUser.nickname)}" data-message-avatar="${escapeAttr(profileUser.avatar || avatarUrl(profileUser.nickname))}">${icon('message')}消息</button>`}
              <button type="button" data-soft-action="分享">${icon('share')}</button>
              <button type="button" data-soft-action="更多">${icon('menu')}</button>
            </div>
          </div>
        </div>
      </div>

      ${state.editingProfile ? renderProfileEditor() : ''}

      <div class="profile-tabs">
        <button class="${state.profileTab === 'works' ? 'is-active' : ''}" data-profile-tab="works">${ownProfile ? '作品' : '视频'} ${publicWorks.length}</button>
        ${ownProfile ? `
        <button class="${state.profileTab === 'liked' ? 'is-active' : ''}" data-profile-tab="liked">喜欢 ${state.library.liked?.length || 0}</button>
        <button class="${state.profileTab === 'collected' ? 'is-active' : ''}" data-profile-tab="collected">收藏 ${state.library.collected?.length || 0}</button>
        <button class="${state.profileTab === 'history' ? 'is-active' : ''}" data-profile-tab="history">观看历史 ${historyCount}</button>
        <button class="${state.profileTab === 'later' ? 'is-active' : ''}" data-profile-tab="later">稍后再看 ${watchLaterCount}</button>
        <button>AI 笔记 ${icon('lock')}</button>
        ` : `
        <button data-soft-action="转发">转发</button>
        <button data-soft-action="已赞">已赞</button>
        `}
      </div>

      <div class="profile-tools">
        <div>
          ${ownProfile && showingWorks
            ? `<button class="chip ${showingPrivateWorks ? '' : 'is-active'}" data-profile-work-filter="public">作品 ${publicWorks.length}</button><button class="chip ${showingPrivateWorks ? 'is-active' : ''}" data-profile-work-filter="private">私密作品 ${privateWorks.length}</button>`
            : `<button class="chip is-active">${profileTabLabel()}</button>`}
          ${ownProfile ? `<button class="chip" data-profile-tab="private">私密作品 ${privateWorks.length}</button>` : ''}
          <button class="chip">合集</button>
          <button class="chip">短剧</button>
        </div>
        ${ownProfile ? '<button class="batch-button" data-soft-action="批量管理">批量管理</button>' : '<span></span>'}
      </div>

      <section class="works-grid">
        ${videos.map(video => renderWorkCard(video)).join('')}
      </section>
      <p class="empty-tip">${emptyText}</p>
    </section>
  `;
}

function renderProfileEditor() {
  const selectedTags = new Set(Array.isArray(state.user.tags) ? state.user.tags : []);
  return `
    <div class="profile-editor-modal" data-profile-editor-backdrop>
    <form class="profile-editor">
      <header class="profile-editor-head">
        <div>
          <strong>编辑资料</strong>
          <span>这些信息会展示在你的 nova 个人主页。</span>
        </div>
        <button type="button" class="batch-button" data-cancel-profile-edit>收起</button>
      </header>
      <section class="profile-editor-section">
        <h2>公开资料</h2>
        <div class="profile-editor-grid">
          <label>
            <span>昵称</span>
            <input name="nickname" value="${state.user.nickname || ''}" />
          </label>
          <label>
            <span>用户名</span>
            <input name="account" value="${state.user.account || state.auth?.account || ''}" readonly />
          </label>
          <label>
            <span>nova号</span>
            <input name="douyinId" value="${state.user.douyinId || ''}" />
          </label>
          <label>
            <span>所在地</span>
            <input name="location" value="${isSetValue(state.user.location) ? state.user.location : ''}" placeholder="选填" />
          </label>
          <label>
            <span>年龄</span>
            <input name="age" value="${isSetValue(state.user.age) ? state.user.age : ''}" placeholder="选填" />
          </label>
          <label class="wide">
            <span>个人简介</span>
            <textarea name="bio" rows="3">${state.user.bio || ''}</textarea>
          </label>
          <div class="profile-field wide">
            <span>感兴趣的分类</span>
            <div class="profile-tag-picker">
              ${PROFILE_INTEREST_CATEGORIES.map(category => `
                <label class="profile-tag-option">
                  <input type="checkbox" name="tags" value="${escapeAttr(category)}" ${selectedTags.has(category) ? 'checked' : ''} />
                  <span>${escapeHtml(category)}</span>
                </label>
              `).join('')}
            </div>
          </div>
        </div>
      </section>
      <section class="profile-editor-section">
        <h2>修改密码</h2>
        <div class="profile-editor-grid">
          <label>
            <span>当前密码</span>
            <input name="currentPassword" type="password" placeholder="修改密码时填写" />
          </label>
          <label>
            <span>新密码</span>
            <input name="newPassword" type="password" placeholder="不修改可留空" />
          </label>
          <label>
            <span>确认新密码</span>
            <input name="confirmNewPassword" type="password" placeholder="再次输入新密码" />
          </label>
        </div>
      </section>
      <footer class="profile-editor-actions">
        <button class="primary-button">保存</button>
        <button type="button" class="batch-button" data-cancel-profile-edit>取消</button>
      </footer>
    </form>
    </div>
  `;
}

function renderWorkCard(video) {
  const ownVideo = state.myWorks.some(item => item.id === video.id);
  return `
    <article class="work-card" data-select-video="${video.id}">
      ${renderVideoMedia(video)}
      ${video.visibility === 'private' ? '<span class="private-badge">私密</span>' : ''}
      <h3>${video.title}</h3>
      ${ownVideo ? `
        <button class="privacy-toggle" data-toggle-privacy="${video.id}">
          ${video.visibility === 'private' ? '设为公开' : '设为私密'}
        </button>
      ` : ''}
    </article>
  `;
}

function renderPanel() {
  const titleMap = {
    upload: '发布作品',
    ai: 'AI搜索',
    live: '直播广场',
    follow: '关注动态',
    history: '观看历史',
    recommend: '推荐频道',
    cinema: '放映厅',
    drama: '短剧'
  };
  return `
    <aside class="side-panel">
      <button class="panel-close" data-close-panel title="关闭">${icon('x')}</button>
      <header>
        <h2>${titleMap[state.activePanel] || '快捷面板'}</h2>
      </header>
      ${state.activePanel === 'upload' ? renderUploadPanel() : state.activePanel === 'history' ? renderHistoryPanel() : renderSoftPanel()}
    </aside>
  `;
}

function renderHistoryPanel() {
  const history = state.history || [];
  return `
    <div class="panel-list history-panel-list">
      ${history.length ? `
        <button class="history-clear-button" data-clear-history>清空观看历史</button>
        ${history.map(video => `
          <article class="history-panel-item">
            <button class="panel-item" data-select-video="${video.id}">
              <img src="${video.coverUrl || PLACEHOLDER_COVER}" alt="" />
              <span>${video.title}</span>
              <small>@${video.author} · ${video.watchedAt || '刚刚看过'}</small>
            </button>
            <button class="history-delete" data-delete-history="${video.id}" title="删除记录">${icon('x')}</button>
          </article>
        `).join('')}
      ` : `
        <div class="history-empty">
          ${icon('history')}
          <strong>暂无观看历史</strong>
          <span>浏览、点击或切换到的视频会出现在这里。</span>
        </div>
      `}
    </div>
  `;
}

function renderUploadPanel() {
  return `
    <form class="upload-form">
      <label>
        <span>作品标题</span>
        <input name="title" placeholder="我的第一条短视频" />
      </label>
      <label>
        <span>分类</span>
        <select name="category">
          ${UPLOAD_CATEGORIES.map(category => `<option value="${category}">${category}</option>`).join('')}
        </select>
      </label>
      <label>
        <span>标签</span>
        <input name="tags" placeholder="日常 生活 记录" />
      </label>
      <label class="file-picker">
        <b>${icon('upload')}</b>
        <span>选择视频文件</span>
        <small>支持 MP4、MOV、WebM、FLV，建议 10 分钟以内</small>
        <input name="file" type="file" accept="video/*,.flv,video/x-flv" />
      </label>
      <label>
        <span>作品简介</span>
        <textarea name="description" rows="4" placeholder="说点什么，添加话题或简介"></textarea>
      </label>
      <label class="inline-check">
        <input name="private" type="checkbox" />
        <span>发布为私密作品</span>
      </label>
      <p class="status-text">${state.uploadStatus}</p>
      <button class="primary-button">${icon('upload')}发布到个人主页</button>
    </form>
  `;
}

function renderSoftPanel() {
  const pool = filteredVideos().slice(0, 5);
  return `
    <div class="panel-list">
      ${pool.map(video => `
        <button class="panel-item" data-select-video="${video.id}">
          <img src="${video.coverUrl || PLACEHOLDER_COVER}" alt="" />
          <span>${video.title}</span>
          <small>${video.reason}</small>
        </button>
      `).join('')}
    </div>
  `;
}

function renderLoginModal() {
  const isCode = state.loginMode === 'code';
  const isPassword = state.loginMode === 'password';
  const isRegister = state.loginMode === 'register';
  const savedAccount = escapeAttr(state.loginDraftAccount || state.auth?.account || '');
  const codeCooldownSeconds = loginCodeCooldownSeconds();
  return `
    <div class="modal-backdrop" data-close-login>
      <section class="login-modal" role="dialog" aria-modal="true" aria-label="登录" data-modal>
        <button class="panel-close" data-close-login title="关闭">${icon('x')}</button>
        <button class="login-back" data-close-login title="返回">${icon('chevron')}</button>
        <h2>${isRegister ? '注册后即可拥有自己的个人主页' : '登录后即可观看喜欢、收藏的视频'}</h2>
        <div class="login-content">
          <div class="login-visual">
            <div class="login-avatar-preview">
              <img src="/src/nova-logo.svg" alt="" />
            </div>
            <h3>每个账号都有独立主页</h3>
            <p>你的作品、喜欢和收藏会跟随账号展示，重新登录后也能回到自己的主页。</p>
          </div>
          <div class="account-login">
            ${isRegister ? `
              <div class="auth-title">
                <strong>注册账号</strong>
                <span>创建账号后会自动登录</span>
              </div>
            ` : `
              <div class="auth-tabs">
                <button type="button" class="${isCode ? 'is-active' : ''}" data-set-login-mode="code">验证码登录</button>
                <button type="button" class="${isPassword ? 'is-active' : ''}" data-set-login-mode="password">密码登录</button>
              </div>
            `}
            <form class="login-form">
              <input name="account" placeholder="邮箱" value="${savedAccount}" autocomplete="username" />
              ${isRegister ? '<input name="nickname" placeholder="昵称" autocomplete="nickname" />' : ''}
              ${isCode ? `
                <div class="code-row">
                  <input name="code" placeholder="请输入验证码" autocomplete="one-time-code" />
                  <button type="button" class="${codeCooldownSeconds > 0 ? 'is-cooling' : ''}" data-send-code ${codeCooldownSeconds > 0 ? 'disabled' : ''}>${codeCooldownSeconds > 0 ? `${codeCooldownSeconds}s后重试` : '获取验证码'}</button>
                </div>
              ` : `<input name="password" type="password" placeholder="密码" autocomplete="${isRegister ? 'new-password' : 'current-password'}" />`}
              ${isRegister ? '<input name="confirmPassword" type="password" placeholder="再次输入密码" autocomplete="new-password" />' : ''}
              <button class="primary-button login-submit">${isRegister ? '注册并登录' : '登录'}</button>
            </form>
            <button type="button" class="auth-switch" data-set-login-mode="${isRegister ? 'password' : 'register'}">
              ${isRegister ? '已有账号？去登录' : '无账号？立即注册'}
            </button>
            <p class="auth-hint">${isRegister ? '注册' : '登录'}即代表同意 用户协议 和 隐私政策</p>
          </div>
        </div>
      </section>
    </div>
  `;
}

function startVoiceSearch() {
  const Recognition = window.SpeechRecognition || window.webkitSpeechRecognition;
  if (!Recognition) {
    showToast('当前浏览器不支持语音搜索');
    return;
  }
  if (state.voiceSearching) {
    window.__novaVoiceRecognition?.stop?.();
    return;
  }
  const recognition = new Recognition();
  window.__novaVoiceRecognition = recognition;
  recognition.lang = 'zh-CN';
  recognition.interimResults = false;
  recognition.maxAlternatives = 1;
  state.voiceSearching = true;
  render();
  recognition.onresult = event => {
    const text = event.results?.[0]?.[0]?.transcript?.trim();
    if (!text) {
      return;
    }
    state.searchKeyword = text;
    state.view = 'home';
    state.activePanel = null;
  };
  recognition.onerror = () => {
    showToast('没有识别到语音，请再试一次');
  };
  recognition.onend = () => {
    state.voiceSearching = false;
    render();
  };
  recognition.start();
}

function bindEvents() {
  document.querySelector('[data-toggle-sidebar]')?.addEventListener('click', () => {
    state.sidebarCollapsed = !state.sidebarCollapsed;
    writeJson(SIDEBAR_COLLAPSED_KEY, state.sidebarCollapsed);
    render();
  });

  document.querySelectorAll('[data-go-home]').forEach(button => {
    button.addEventListener('click', () => {
      state.view = 'home';
      state.activePanel = null;
      render();
    });
  });

  document.querySelectorAll('[data-nav]').forEach(button => {
    button.addEventListener('click', () => {
      handleNav(button.dataset.nav);
    });
  });

  document.querySelector('[data-follow-restart]')?.addEventListener('click', () => {
    const firstVideo = state.followVideos[0];
    state.followFeedEnded = false;
    if (firstVideo) {
      state.currentIndex = state.videos.findIndex(video => video.id === firstVideo.id);
      if (state.currentIndex < 0) {
        state.videos = [firstVideo, ...state.videos];
        state.currentIndex = 0;
      }
    }
    render();
  });

  document.querySelectorAll('[data-category]').forEach(button => {
    button.addEventListener('click', () => {
      state.activeCategory = button.dataset.category;
      render();
      recordCurrentViewVideo();
    });
  });

  document.querySelectorAll('[data-profile-tab], [data-menu-profile-tab]').forEach(button => {
    button.addEventListener('click', event => {
      event.stopPropagation();
      state.profileTab = button.dataset.profileTab || button.dataset.menuProfileTab;
      if (state.profileTab === 'private') {
        state.profileTab = 'works';
        state.profileWorkFilter = 'private';
      } else if (state.profileTab === 'works') {
        state.profileWorkFilter = 'public';
      }
      if (button.dataset.menuProfileTab) {
        state.profileOwner = null;
        state.profileOwnerWorks = [];
      }
      state.view = 'profile';
      state.activePanel = null;
      render();
    });
  });

  document.querySelectorAll('[data-profile-work-filter]').forEach(button => {
    button.addEventListener('click', event => {
      event.stopPropagation();
      state.profileTab = 'works';
      state.profileWorkFilter = button.dataset.profileWorkFilter || 'public';
      state.view = 'profile';
      state.activePanel = null;
      render();
    });
  });

  document.querySelector('[data-menu-profile]')?.addEventListener('click', event => {
    event.stopPropagation();
    state.profileOwner = null;
    state.profileOwnerWorks = [];
    state.view = 'profile';
    state.profileTab = 'works';
    state.profileWorkFilter = 'public';
    state.activePanel = null;
    render();
  });

  document.querySelector('[data-open-history]')?.addEventListener('click', event => {
    event.stopPropagation();
    state.avatarMenuView = 'history';
    render();
  });

  document.querySelector('[data-close-history]')?.addEventListener('click', event => {
    event.stopPropagation();
    state.avatarMenuView = 'main';
    render();
  });

  document.querySelector('[data-clear-history]')?.addEventListener('click', event => {
    event.stopPropagation();
    state.history = [];
    writeJson(historyStorageKey(), state.history);
    if (isLoggedIn()) {
      api(`/users/${encodeURIComponent(state.auth.userId)}/history`, { method: 'DELETE' }, null);
    }
    showToast('观看历史已清空');
  });

  document.querySelectorAll('[data-delete-history]').forEach(button => {
    button.addEventListener('click', event => {
      event.stopPropagation();
      state.history = state.history.filter(video => video.id !== button.dataset.deleteHistory);
      writeJson(historyStorageKey(), state.history);
      if (isLoggedIn()) {
        api(`/videos/${encodeURIComponent(button.dataset.deleteHistory)}/history?userId=${encodeURIComponent(state.auth.userId)}`, { method: 'DELETE' }, null);
      }
      render();
    });
  });

  document.querySelector('.search-box')?.addEventListener('submit', event => {
    event.preventDefault();
    state.searchKeyword = new FormData(event.currentTarget).get('keyword') || '';
    state.view = 'home';
    render();
  });

  document.querySelector('[data-voice-search]')?.addEventListener('click', startVoiceSearch);

  document.querySelectorAll('[data-ai-suggestion]').forEach(button => {
    button.addEventListener('click', () => {
      state.aiQuestion = button.dataset.aiSuggestion || '';
      askAi(state.aiQuestion);
    });
  });

  document.querySelector('[data-ai-clear]')?.addEventListener('click', () => {
    state.aiMessages = defaultAiMessages();
    state.aiQuestion = '';
    state.aiAnswer = '';
    state.aiResults = [];
    persistAiMessages();
    render();
  });

  const aiForm = document.querySelector('.ai-search-form');
  const aiInput = aiForm?.querySelector('[name="question"]');
  const aiSubmit = aiForm?.querySelector('.ai-submit');
  aiInput?.addEventListener('input', () => {
    state.aiQuestion = aiInput.value;
    const hasQuestion = Boolean(state.aiQuestion.trim());
    aiSubmit?.classList.toggle('can-send', hasQuestion);
    if (aiSubmit && !state.aiLoading) {
      aiSubmit.innerHTML = icon(hasQuestion ? 'arrowUp' : 'mic');
    }
  });
  aiInput?.addEventListener('keydown', event => {
    if (event.key === 'Enter' && !event.shiftKey) {
      event.preventDefault();
      askAi(aiInput.value);
    }
  });

  aiForm?.addEventListener('submit', event => {
    event.preventDefault();
    askAi(new FormData(event.currentTarget).get('question') || '');
  });

  document.querySelectorAll('[data-open-profile]').forEach(button => {
    button.addEventListener('click', () => {
      if (!isLoggedIn()) {
        state.showLogin = true;
      } else {
        state.profileOwner = null;
        state.profileOwnerWorks = [];
        state.view = 'profile';
        state.activePanel = null;
      }
      render();
    });
  });

  document.querySelectorAll('[data-open-detail]').forEach(button => {
    button.addEventListener('click', event => {
      event.stopPropagation();
      selectVideo(button.dataset.openDetail);
    });
  });

  document.querySelectorAll('[data-open-author-profile]').forEach(button => {
    button.addEventListener('click', event => {
      event.stopPropagation();
      openAuthorProfile(button.dataset.authorVideo, button.dataset.openAuthorProfile);
    });
  });

  document.querySelectorAll('[data-follow-user]').forEach(button => {
    button.addEventListener('click', event => {
      event.stopPropagation();
      toggleFollowUser(button.dataset.followUser, button);
    });
  });

  document.querySelectorAll('[data-open-comments]').forEach(button => {
    button.addEventListener('click', event => {
      event.stopPropagation();
      state.recommendPanel = state.recommendPanel === 'comments' ? null : 'comments';
      render();
      if (state.recommendPanel === 'comments') {
        loadComments(button.dataset.openComments);
      }
    });
  });

  document.querySelector('[data-close-recommend-panel]')?.addEventListener('click', event => {
    event.stopPropagation();
    state.recommendPanel = null;
    render();
  });

  document.querySelector('[data-open-login]')?.addEventListener('click', () => {
    state.showLogin = true;
    render();
  });

  document.querySelector('[data-toggle-notifications]')?.addEventListener('click', async event => {
    event.stopPropagation();
    if (!state.notificationOpen) {
      await loadDirectMessages();
    }
    state.notificationOpen = !state.notificationOpen;
    render();
  });

  document.querySelector('.notification-panel')?.addEventListener('click', event => event.stopPropagation());

  document.querySelectorAll('[data-notification-tab]').forEach(button => {
    button.addEventListener('click', async event => {
      event.stopPropagation();
      state.notificationTab = button.dataset.notificationTab;
      if (state.notificationTab === 'messages' || state.notificationTab === 'all') {
        await loadDirectMessages();
      }
      render();
    });
  });

  document.querySelector('[data-logout]')?.addEventListener('click', event => {
    event.stopPropagation();
    logout();
  });

  document.querySelectorAll('.avatar-menu-wrap').forEach(menu => {
    menu.querySelector('[data-avatar-trigger]')?.addEventListener('click', event => {
      event.stopPropagation();
      state.notificationOpen = false;
      document.querySelectorAll('.notification-wrap.is-open').forEach(panel => panel.classList.remove('is-open'));
      const shouldOpen = !menu.classList.contains('is-menu-open');
      document.querySelectorAll('.avatar-menu-wrap.is-menu-open').forEach(openMenu => openMenu.classList.remove('is-menu-open'));
      if (shouldOpen) {
        menu.classList.add('is-menu-open');
      }
    });
    menu.querySelector('.avatar-menu')?.addEventListener('click', event => event.stopPropagation());
  });

  if (!window.__novaAvatarOutsideClickBound) {
    document.addEventListener('click', event => {
      if (!event.target.closest('.avatar-menu-wrap')) {
        document.querySelectorAll('.avatar-menu-wrap.is-menu-open').forEach(menu => menu.classList.remove('is-menu-open'));
      }
    });
    window.__novaAvatarOutsideClickBound = true;
  }

  if (!window.__novaNotificationOutsideClickBound) {
    document.addEventListener('click', event => {
      if (state.notificationOpen && !event.target.closest('.notification-wrap')) {
        state.notificationOpen = false;
        render();
      }
    });
    window.__novaNotificationOutsideClickBound = true;
  }

  const recommendPage = document.querySelector('[data-recommend-page]');
  if (recommendPage) {
    let wheelDelta = 0;
    let wheelResetTimer = null;
    let touchStartX = 0;
    let touchStartY = 0;
    recommendPage.addEventListener('wheel', event => {
      if (event.target?.closest?.('.recommend-comment-panel, .recommend-bottom-bar')) {
        return;
      }
      const delta = Math.abs(event.deltaY) >= Math.abs(event.deltaX) ? event.deltaY : event.deltaX;
      if (Math.abs(delta) < 4) {
        return;
      }
      event.preventDefault();
      wheelDelta += delta;
      window.clearTimeout(wheelResetTimer);
      wheelResetTimer = window.setTimeout(() => {
        wheelDelta = 0;
      }, 180);
      if (Math.abs(wheelDelta) >= RECOMMEND_WHEEL_THRESHOLD) {
        navigateRecommend(wheelDelta > 0 ? 1 : -1);
        wheelDelta = 0;
      }
    }, { passive: false });
    recommendPage.addEventListener('touchstart', event => {
      const touch = event.touches?.[0];
      if (!touch) {
        return;
      }
      touchStartX = touch.clientX;
      touchStartY = touch.clientY;
    }, { passive: true });
    recommendPage.addEventListener('touchend', event => {
      if (event.target?.closest?.('.recommend-comment-panel, .recommend-bottom-bar')) {
        return;
      }
      const touch = event.changedTouches?.[0];
      if (!touch) {
        return;
      }
      const deltaX = touchStartX - touch.clientX;
      const deltaY = touchStartY - touch.clientY;
      if (Math.abs(deltaY) > 62 && Math.abs(deltaY) > Math.abs(deltaX) * 1.2) {
        navigateRecommend(deltaY > 0 ? 1 : -1);
      }
    }, { passive: true });
  }

  document.onkeydown = state.view === 'detail' || state.view === 'recommend'
    ? event => {
        if (event.target?.matches?.('input, textarea, select, [contenteditable="true"]')) {
          return;
        }
        if (event.key === 'ArrowDown') {
          event.preventDefault();
          state.view === 'recommend' ? navigateRecommend(1) : navigateDetail(1);
        }
        if (event.key === 'ArrowUp') {
          event.preventDefault();
          state.view === 'recommend' ? navigateRecommend(-1) : navigateDetail(-1);
        }
      }
    : null;

  document.querySelector('[data-edit-profile]')?.addEventListener('click', () => {
    state.editingProfile = true;
    render();
  });

  document.querySelectorAll('[data-cancel-profile-edit]').forEach(button => {
    button.addEventListener('click', () => {
      state.editingProfile = false;
      render();
    });
  });

  document.querySelector('[data-profile-editor-backdrop]')?.addEventListener('click', event => {
    if (event.target === event.currentTarget) {
      state.editingProfile = false;
      render();
    }
  });

  document.querySelector('[data-close-panel]')?.addEventListener('click', () => {
    state.activePanel = null;
    render();
  });

  document.querySelectorAll('[data-message-user]').forEach(button => {
    button.addEventListener('click', event => {
      event.stopPropagation();
      openChat({
        id: button.dataset.messageUser,
        name: button.dataset.messageName,
        avatar: button.dataset.messageAvatar
      });
    });
  });

  document.querySelectorAll('[data-open-chat]').forEach(button => {
    button.addEventListener('click', event => {
      event.stopPropagation();
      const message = directMessages().find(item => item.id === button.dataset.openChat);
      if (message) {
        state.directMessages = (state.directMessages || []).map(item => item.id === message.id ? { ...item, unread: false } : item);
      }
      openChat(message);
    });
  });

  document.querySelectorAll('[data-close-chat]').forEach(button => {
    button.addEventListener('click', event => {
      if (event.target !== event.currentTarget && button.classList.contains('chat-backdrop')) {
        return;
      }
      event.stopPropagation();
      state.activeChatId = null;
      state.activeChatUser = null;
      state.activeChatMessages = [];
      render();
    });
  });

  document.querySelector('[data-chat-modal]')?.addEventListener('click', event => event.stopPropagation());
  document.querySelector('[data-chat-form]')?.addEventListener('submit', submitChatMessage);

  document.querySelectorAll('[data-soft-action]').forEach(button => {
    button.addEventListener('click', () => showToast(`${button.dataset.softAction}功能已加入界面占位`));
  });

  document.querySelectorAll('[data-select-video]').forEach(card => {
    card.addEventListener('click', () => {
      if (card.dataset.notificationRead) {
        markNotificationRead(card.dataset.notificationRead);
      }
      state.notificationOpen = false;
      selectVideo(card.dataset.selectVideo);
    });
  });

  document.querySelectorAll('[data-action]').forEach(button => {
    button.addEventListener('click', event => {
      event.stopPropagation();
      interact(button.dataset.action, button);
    });
  });

  document.querySelectorAll('[data-toggle-privacy]').forEach(button => {
    button.addEventListener('click', event => {
      event.stopPropagation();
      togglePrivacy(button.dataset.togglePrivacy);
    });
  });

  bindCommentForms();

  document.querySelector('.upload-form')?.addEventListener('submit', uploadVideo);
  document.querySelector('.profile-editor')?.addEventListener('submit', saveProfile);
  document.querySelector('[data-avatar-file]')?.addEventListener('change', uploadAvatar);
  const loginForm = document.querySelector('.login-form');
  loginForm?.addEventListener('submit', submitLogin);
  loginForm?.addEventListener('input', () => {
    const account = new FormData(loginForm).get('account')?.trim() || '';
    state.loginDraftAccount = account;
    updateLoginSubmitState(loginForm);
  });
  if (loginForm) {
    updateLoginSubmitState(loginForm);
  }
  updateLoginCodeButtons();
  ensureLoginCodeCooldownTicker();
  document.querySelector('[data-send-code]')?.addEventListener('click', sendLoginCode);
  document.querySelectorAll('[data-set-login-mode]').forEach(button => {
    button.addEventListener('click', () => {
      const form = button.closest('.account-login')?.querySelector('.login-form');
      const account = form ? new FormData(form).get('account')?.trim() : '';
      state.loginDraftAccount = account || state.loginDraftAccount;
      state.loginMode = button.dataset.setLoginMode;
      render();
    });
  });
  document.querySelector('.login-back')?.addEventListener('click', () => {
    state.showLogin = false;
    render();
  });

  document.querySelectorAll('[data-close-login]').forEach(element => {
    element.addEventListener('click', event => {
      const isBackdrop = element.classList.contains('modal-backdrop');
      if (isBackdrop && event.target !== element) {
        return;
      }
      state.showLogin = false;
      render();
    });
  });

  document.querySelectorAll('.media-frame').forEach(frame => {
    const video = frame.querySelector('video');
    if (!video) {
      return;
    }
    frame.addEventListener('mouseenter', () => video.play?.().catch(() => {}));
    frame.addEventListener('mouseleave', () => {
      if (!video.controls) {
        video.pause?.();
      }
    });
  });

  document.querySelectorAll('.avatar-preview-card').forEach(card => {
    const playPreview = () => {
      card.querySelectorAll('video').forEach(video => video.play?.().catch(() => {}));
    };
    const pausePreview = () => {
      card.querySelectorAll('video').forEach(video => {
        video.pause?.();
        video.currentTime = 0;
      });
    };
    card.addEventListener('mouseenter', playPreview);
    card.addEventListener('focusin', playPreview);
    card.addEventListener('mouseleave', pausePreview);
    card.addEventListener('focusout', event => {
      if (!card.contains(event.relatedTarget)) {
        pausePreview();
      }
    });
  });

  document.querySelectorAll('video').forEach(video => {
    video.addEventListener('play', () => {
      const videoId = video.dataset.videoId;
      if (video.dataset.countView !== 'true' || !videoId || video.dataset.viewCountedForPlay === 'true') {
        return;
      }
      video.dataset.viewCountedForPlay = 'true';
      recordVideoView(videoId);
    });
    video.addEventListener('ended', () => {
      video.dataset.viewCountedForPlay = '';
      handleRecommendVideoEnded(video.dataset.videoId);
    });
    video.addEventListener('error', () => {
      if (video.src !== DEMO_VIDEO_URL) {
        video.src = DEMO_VIDEO_URL;
      }
    });
  });
  prepareVideoFirstFrames();
  bindRecommendControls();
}

function prepareVideoFirstFrames() {
  document.querySelectorAll('.media-frame.has-video-preview video, .recommend-transition-ghost > video').forEach(video => {
    const frame = video.closest('.media-frame, .recommend-transition-ghost');
    if (!frame || video.dataset.firstFrameReady === 'true') {
      return;
    }
    video.muted = true;
    video.preload = 'auto';

    const markReady = () => {
      video.dataset.firstFrameReady = 'true';
      frame.classList.add('is-frame-ready');
    };
    const seekFirstFrame = () => {
      if (video.dataset.firstFrameSeeked === 'true') {
        return;
      }
      video.dataset.firstFrameSeeked = 'true';
      try {
        const target = Number.isFinite(video.duration) && video.duration > 0
          ? Math.min(1.2, Math.max(0.45, video.duration * 0.03), Math.max(0.05, video.duration - 0.05))
          : 0.8;
        if (Math.abs(video.currentTime - target) > 0.05) {
          video.currentTime = target;
        } else {
          markReady();
        }
      } catch {
        markReady();
      }
    };

    video.addEventListener('seeked', markReady, { once: true });
    video.addEventListener('canplay', () => {
      if (video.dataset.firstFrameSeeked === 'true') {
        markReady();
      }
    }, { once: true });
    video.addEventListener('error', markReady, { once: true });

    if (video.readyState >= 1) {
      seekFirstFrame();
    } else {
      video.addEventListener('loadedmetadata', seekFirstFrame, { once: true });
    }
    video.load?.();
  });
}

function bindRecommendControls() {
  const player = document.querySelector('.recommend-player');
  const video = player?.querySelector('video');
  if (!player || !video) {
    return;
  }
  const playButton = player.querySelector('[data-recommend-play]');
  const timeLabel = player.querySelector('[data-recommend-time]');
  const progress = player.querySelector('[data-recommend-progress]');
  const speedButton = player.querySelector('[data-recommend-speed]');
  const muteButton = player.querySelector('[data-recommend-mute]');
  const speeds = [1, 1.25, 1.5, 2, 0.75];
  let speedIndex = 0;

  const formatTime = seconds => {
    const value = Number.isFinite(seconds) ? Math.max(0, Math.floor(seconds)) : 0;
    const minutes = Math.floor(value / 60).toString().padStart(2, '0');
    const rest = (value % 60).toString().padStart(2, '0');
    return `${minutes}:${rest}`;
  };
  const updateTime = () => {
    if (timeLabel) {
      timeLabel.textContent = `${formatTime(video.currentTime)} / ${formatTime(video.duration)}`;
    }
    if (progress && Number.isFinite(video.duration) && video.duration > 0) {
      progress.value = String(Math.round((video.currentTime / video.duration) * 1000));
    }
  };
  const updatePlayButton = () => {
    if (playButton) {
      playButton.innerHTML = icon(video.paused ? 'play' : 'pause');
    }
  };
  const updateMuteButton = () => {
    if (muteButton) {
      muteButton.classList.toggle('is-active', !video.muted);
      muteButton.title = video.muted ? '开启声音' : '关闭声音';
    }
  };
  const updateOrientation = () => {
    const isPortrait = video.videoHeight > video.videoWidth;
    player.classList.toggle('is-portrait', isPortrait);
  };

  if (video.readyState >= 1) {
    updateOrientation();
    updateTime();
  }
  video.addEventListener('loadedmetadata', () => {
    updateOrientation();
    updateTime();
  });
  video.addEventListener('timeupdate', updateTime);
  video.addEventListener('play', updatePlayButton);
  video.addEventListener('pause', updatePlayButton);
  video.addEventListener('volumechange', updateMuteButton);
  playButton?.addEventListener('click', event => {
    event.stopPropagation();
    if (video.paused) {
      video.muted = false;
      video.volume = 1;
      video.play?.().catch(() => {});
    } else {
      video.pause?.();
    }
  });
  progress?.addEventListener('input', event => {
    event.stopPropagation();
    if (Number.isFinite(video.duration) && video.duration > 0) {
      video.currentTime = (Number(progress.value) / 1000) * video.duration;
    }
  });
  player.querySelectorAll('[data-recommend-toggle]').forEach(button => {
    button.addEventListener('click', event => {
      event.stopPropagation();
      button.classList.toggle('is-active');
      if (button.dataset.recommendToggle === 'clear') {
        player.classList.toggle('is-clear', button.classList.contains('is-active'));
      }
    });
  });
  speedButton?.addEventListener('click', event => {
    event.stopPropagation();
    speedIndex = (speedIndex + 1) % speeds.length;
    video.playbackRate = speeds[speedIndex];
    speedButton.textContent = speeds[speedIndex] === 1 ? '倍速' : `${speeds[speedIndex]}x`;
    speedButton.classList.toggle('is-active', speeds[speedIndex] !== 1);
  });
  muteButton?.addEventListener('click', event => {
    event.stopPropagation();
    video.muted = !video.muted;
    if (!video.muted) {
      video.volume = 1;
      video.play?.().catch(() => {});
    }
    updateMuteButton();
  });
  player.querySelector('[data-recommend-fullscreen]')?.addEventListener('click', event => {
    event.stopPropagation();
    if (document.fullscreenElement) {
      document.exitFullscreen?.();
    } else {
      player.requestFullscreen?.();
    }
  });
  updatePlayButton();
  video.muted = false;
  video.volume = 1;
  updateMuteButton();
  video.play?.().catch(() => {
    video.muted = true;
    updateMuteButton();
    video.play?.().catch(() => {});
  });
}

function updateLoginSubmitState(form) {
  const data = new FormData(form);
  const account = data.get('account')?.trim() || '';
  const password = data.get('password') || '';
  const confirmPassword = data.get('confirmPassword') || '';
  const nickname = data.get('nickname')?.trim() || '';
  const code = data.get('code')?.trim() || '';
  const isReady = state.loginMode === 'code'
    ? account.includes('@') && Boolean(code)
    : state.loginMode === 'register'
      ? account.includes('@') && Boolean(nickname) && password.length >= 6 && password === confirmPassword
      : account.includes('@') && password.length >= 6;
  form.querySelector('.login-submit')?.classList.toggle('is-ready', isReady);
}

async function openChat(targetUser) {
  if (!isLoggedIn()) {
    state.showLogin = true;
    render();
    return;
  }
  const id = targetUser?.id || targetUser?.userId;
  if (!id) {
    showToast('暂时无法获取对方账号');
    return;
  }
  if (id === state.auth.userId) {
    showToast('不能给自己发私信');
    return;
  }
  state.notificationOpen = false;
  state.activeChatId = id;
  state.activeChatUser = {
    id,
    name: targetUser.name || targetUser.nickname || 'nova 用户',
    avatar: targetUser.avatar || avatarUrl(targetUser.name || targetUser.nickname || id)
  };
  state.activeChatMessages = [];
  await loadChatThread(id);
}

async function submitChatMessage(event) {
  event.preventDefault();
  if (!isLoggedIn() || !state.activeChatId) {
    state.showLogin = true;
    render();
    return;
  }
  const form = event.currentTarget;
  const input = form.querySelector('[name="content"]');
  const content = input?.value?.trim() || '';
  if (!content) {
    return;
  }
  state.chatLoading = true;
  render();
  const message = await api(
    `/social/messages/${encodeURIComponent(state.activeChatId)}?senderId=${encodeURIComponent(state.auth.userId)}`,
    {
      method: 'POST',
      body: JSON.stringify({ content })
    },
    null
  );
  state.chatLoading = false;
  if (!message) {
    showToast(state.lastApiError || '私信发送失败');
    return;
  }
  state.activeChatMessages = [...(state.activeChatMessages || []), message];
  await loadDirectMessages();
  render();
  scrollChatToBottom();
}

function scrollChatToBottom() {
  requestAnimationFrame(() => {
    const scroller = document.querySelector('[data-chat-scroll]');
    if (scroller) {
      scroller.scrollTop = scroller.scrollHeight;
    }
  });
}

async function handleNav(id) {
  if (id === 'home') {
    state.view = 'home';
    state.recommendScene = 'recommend';
    state.activePanel = null;
  } else if (id === 'recommend') {
    state.recommendScene = 'recommend';
    state.followFeedEnded = false;
    await reloadRecommendVideos();
    const nextVideo = filteredVideos()[0] || allKnownVideos()[0];
    if (nextVideo) {
      state.detailVideoId = nextVideo.id;
      state.detailReturnView = 'recommend';
      if (!state.videos.some(video => video.id === nextVideo.id)) {
        state.videos = [nextVideo, ...state.videos];
      }
      state.currentIndex = state.videos.findIndex(video => video.id === nextVideo.id);
      state.view = 'recommend';
      state.activePanel = null;
      addToHistory(nextVideo);
    }
  } else if (id === 'follow') {
    if (!isLoggedIn()) {
      state.showLogin = true;
    } else {
      state.recommendScene = 'follow';
      state.followFeedEnded = false;
      await reloadFollowVideos();
      const nextVideo = state.followVideos[0];
      if (nextVideo && !state.videos.some(video => video.id === nextVideo.id)) {
        state.videos = [nextVideo, ...state.videos];
      }
      if (nextVideo) {
        state.currentIndex = state.videos.findIndex(video => video.id === nextVideo.id);
      }
      state.view = 'recommend';
      state.activePanel = null;
      state.recommendPanel = null;
      if (nextVideo) {
        addToHistory(nextVideo);
      }
    }
  } else if (id === 'ai') {
    state.view = 'ai';
    state.activePanel = null;
  } else if (id === 'profile') {
    if (isLoggedIn()) {
      state.profileOwner = null;
      state.profileOwnerWorks = [];
      state.view = 'profile';
      state.activePanel = null;
    } else {
      state.showLogin = true;
    }
  } else if (id === 'upload') {
    if (isLoggedIn()) {
      state.activePanel = 'upload';
    } else {
      state.showLogin = true;
    }
  } else {
    state.view = 'home';
    state.activePanel = id;
  }
  render();
  recordCurrentViewVideo();
}

async function askAi(question) {
  const text = String(question || '').trim();
  if (!text) {
    showToast('请输入想问 noval 的内容');
    return;
  }
  if (state.aiLoading) {
    return;
  }

  state.aiMessages = state.aiMessages?.length ? state.aiMessages : defaultAiMessages();
  state.aiMessages = [...state.aiMessages, aiMessage('user', text)];
  state.aiQuestion = '';
  state.aiLoading = true;
  state.aiAnswer = '';
  state.aiResults = [];
  persistAiMessages();
  render();

  const result = await api('/search/ai', {
    method: 'POST',
    body: JSON.stringify({ question: text })
  }, null);

  state.aiLoading = false;
  state.aiAnswer = result?.answer || 'noval 暂时没有返回结果，请检查后端配置。';
  state.aiResults = [];
  state.aiMessages = [
    ...(state.aiMessages || []),
    aiMessage('assistant', state.aiAnswer)
  ];
  persistAiMessages();
  render();
}

function selectVideo(videoId) {
  const knownVideos = allKnownVideos();
  const selected = knownVideos.find(video => video.id === videoId);
  if (selected && !state.videos.some(video => video.id === videoId)) {
    state.videos = [selected, ...state.videos];
  }
  if (selected) {
    addToHistory(selected);
  }
  const index = state.videos.findIndex(video => video.id === videoId);
  if (index >= 0) {
    state.currentIndex = index;
    state.detailVideoId = videoId;
    state.detailReturnView = state.view === 'detail' ? state.detailReturnView : state.view;
    state.view = 'detail';
    state.activePanel = null;
    render();
    loadComments(videoId);
    document.querySelector(`[data-video-id="${videoId}"]`)?.play?.().catch(() => {});
  }
}

async function openAuthorProfile(videoId, authorId) {
  const video = allKnownVideos().find(item => item.id === videoId) || detailVideo();
  const resolvedAuthorId = authorId || video?.authorId || (video?.author === state.user.nickname ? state.auth?.userId : 'u10001');
  if (resolvedAuthorId && resolvedAuthorId === state.auth?.userId) {
    state.profileOwner = null;
    state.profileOwnerWorks = [];
    state.profileTab = 'works';
    state.profileWorkFilter = 'public';
    state.view = 'profile';
    render();
    return;
  }
  const [profile, works] = await Promise.all([
    resolvedAuthorId ? api(`/users/${encodeURIComponent(resolvedAuthorId)}/profile${state.auth?.userId ? `?viewerId=${encodeURIComponent(state.auth.userId)}` : ''}`, {}, null) : null,
    resolvedAuthorId ? api(`/users/${encodeURIComponent(resolvedAuthorId)}/works`, {}, []) : []
  ]);
  state.profileOwner = cleanUser(profile || {
    id: resolvedAuthorId || video?.author || 'author',
    nickname: video?.author || 'nova',
    avatar: video?.authorAvatar || avatarUrl(video?.author || 'nova'),
    bio: video?.reason || '这个博主正在 nova 创作。',
    bio: authorBioFallback(video?.author),
    douyinId: resolvedAuthorId || video?.author || 'nova',
    followers: 0,
    following: 0,
    likes: video?.likes || 0
  });
  state.profileOwner.bio = normalizeAuthorBio(state.profileOwner, video);
  state.profileOwner.id = profile?.userId || profile?.id || resolvedAuthorId || state.profileOwner.id;
  state.profileOwnerWorks = cleanVideos(works, video ? [video] : []).filter(item => item.visibility !== 'private');
  state.profileTab = 'works';
  state.profileWorkFilter = 'public';
  state.view = 'profile';
  state.activePanel = null;
  render();
}

async function toggleFollowUser(targetUserId, button = null) {
  if (!isLoggedIn()) {
    state.showLogin = true;
    render();
    return;
  }
  if (!targetUserId || targetUserId === state.auth.userId) {
    showToast('不能关注自己');
    return;
  }
  button?.setAttribute('disabled', 'true');
  const result = await api(`/social/follow/${encodeURIComponent(targetUserId)}?followerId=${encodeURIComponent(state.auth.userId)}`, {
    method: 'POST'
  }, null);
  button?.removeAttribute('disabled');
  if (!result) {
    showToast(state.lastApiError || '关注失败，请稍后再试');
    return;
  }
  const followed = Boolean(result.following);
  if (state.profileOwner && (state.profileOwner.id === targetUserId || state.profileOwner.userId === targetUserId)) {
    state.profileOwner = {
      ...state.profileOwner,
      followed,
      followers: Number(result.followers ?? state.profileOwner.followers ?? 0),
      following: Number(result.followingCount ?? state.profileOwner.following ?? 0),
      likes: Number(result.likes ?? state.profileOwner.likes ?? 0)
    };
  }
  const markAuthorFollowed = video => video.authorId === targetUserId ? { ...video, followed } : video;
  state.videos = state.videos.map(markAuthorFollowed);
  state.followVideos = state.followVideos.map(markAuthorFollowed);
  state.myWorks = state.myWorks.map(markAuthorFollowed);
  state.profileOwnerWorks = state.profileOwnerWorks.map(markAuthorFollowed);
  state.library = {
    liked: (state.library.liked || []).map(markAuthorFollowed),
    collected: (state.library.collected || []).map(markAuthorFollowed),
    watchLater: (state.library.watchLater || []).map(markAuthorFollowed)
  };
  state.history = (state.history || []).map(markAuthorFollowed);
  state.user = {
    ...state.user,
    following: Math.max(0, Number(state.user.following || 0) + (followed ? 1 : -1))
  };
  writeJson(USER_KEY, state.user);
  writeJson(userStorageKey(), state.user);
  writeJson(userStorageKeyByAccount(state.user.account), state.user);
  if (state.view === 'recommend' && state.recommendScene === 'follow') {
    await reloadFollowVideos();
  }
  showToast(followed ? '已关注' : '已取消关注');
  render();
}

function addToHistory(video) {
  if (!isLoggedIn()) {
    return;
  }
  const item = {
    ...video,
    watchedAt: '刚刚看过'
  };
  state.history = [item, ...(state.history || []).filter(record => record.id !== video.id)].slice(0, 30);
  writeJson(historyStorageKey(), state.history);
  api(`/videos/${encodeURIComponent(video.id)}/history?userId=${encodeURIComponent(state.auth.userId)}`, { method: 'POST' }, null);
}

function applyVideoViews(videoId, views) {
  const nextViews = Math.max(0, Number(views) || 0);
  const apply = video => video?.id === videoId ? { ...video, views: nextViews } : video;
  state.videos = (state.videos || []).map(apply);
  state.followVideos = (state.followVideos || []).map(apply);
  state.myWorks = (state.myWorks || []).map(apply);
  state.profileOwnerWorks = (state.profileOwnerWorks || []).map(apply);
  state.history = (state.history || []).map(apply);
  state.library = {
    liked: (state.library.liked || []).map(apply),
    collected: (state.library.collected || []).map(apply),
    watchLater: (state.library.watchLater || []).map(apply)
  };
  writeJson(historyStorageKey(), state.history);
  writeJson(libraryStorageKey(), state.library);
  document.querySelectorAll('[data-view-count]').forEach(element => {
    if (element.dataset.viewCount === videoId) {
      element.innerHTML = `${icon('play')}${formatNumber(nextViews)}`;
    }
  });
}

function applyVideoShares(videoId, shares) {
  const nextShares = Math.max(0, Number(shares) || 0);
  syncVideoEverywhere(videoId, { shares: nextShares });
}

function shareTextForVideo(video, result = null) {
  const playerUrl = document.querySelector(`[data-video-id="${CSS.escape(video.id)}"]`)?.src || '';
  const minioUrl = playerUrl || video.videoUrl || result?.shareUrl || '';
  return `${video.title}：${minioUrl}`;
}

async function copyShareText(text) {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    const textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.setAttribute('readonly', '');
    textarea.style.position = 'fixed';
    textarea.style.left = '-9999px';
    document.body.appendChild(textarea);
    textarea.select();
    const copied = document.execCommand('copy');
    textarea.remove();
    return copied;
  }
}

async function recordVideoView(videoId) {
  const video = allKnownVideos().find(item => item.id === videoId);
  if (!video) {
    return;
  }
  const optimisticViews = (Number(video.views) || 0) + 1;
  applyVideoViews(videoId, optimisticViews);
  const userQuery = state.auth?.userId ? `?userId=${encodeURIComponent(state.auth.userId)}` : '';
  const result = await api(`/videos/${encodeURIComponent(videoId)}/view${userQuery}`, { method: 'POST' }, null);
  if (Number(result?.views) > 0) {
    applyVideoViews(videoId, result.views);
  }
}

function handleRecommendVideoEnded(videoId) {
  if (state.view !== 'recommend' || state.recommendScene !== 'follow') {
    return;
  }
  const videos = filteredVideos();
  const currentIndex = videos.findIndex(video => video.id === videoId);
  if (currentIndex >= 0 && currentIndex < videos.length - 1) {
    navigateRecommend(1, { fromEnded: true });
    return;
  }
  state.followFeedEnded = true;
  render();
}

function recordCurrentViewVideo() {
  const video = state.view === 'detail'
    ? detailVideo()
    : (state.view === 'home' || state.view === 'recommend') && !state.activePanel
      ? currentVideo()
      : null;
  if (video) {
    addToHistory(video);
  }
}

function navigateRecommend(direction, options = {}) {
  if (state.view !== 'recommend') {
    return;
  }
  const now = Date.now();
  if (!options.fromEnded && navigateRecommend.lastRun && now - navigateRecommend.lastRun < RECOMMEND_TRANSITION_MS) {
    return;
  }
  navigateRecommend.lastRun = now;
  const videos = filteredVideos();
  if (!videos.length) {
    return;
  }
  const selected = currentVideo();
  const currentVideoId = videos.some(video => video.id === selected?.id) ? selected.id : videos[0]?.id;
  const currentIndex = Math.max(0, videos.findIndex(video => video.id === currentVideoId));
  const rawNextIndex = currentIndex + direction;
  if (state.recommendScene === 'follow' && (rawNextIndex < 0 || rawNextIndex >= videos.length)) {
    if (rawNextIndex >= videos.length) {
      state.followFeedEnded = true;
      render();
    } else {
      showToast('已经是第一条关注视频了');
    }
    return;
  }
  const nextIndex = (rawNextIndex + videos.length) % videos.length;
  const nextVideo = videos[nextIndex];
  const previousVideo = videos[currentIndex] || selected;
  if (nextVideo?.id !== previousVideo?.id) {
    state.recommendTransition = {
      direction: direction > 0 ? 1 : -1,
      from: previousVideo ? { ...previousVideo, coverUrl: previousVideo.coverUrl || '' } : null,
      toId: nextVideo.id,
      startedAt: now
    };
  }
  state.followFeedEnded = false;
  state.currentIndex = state.videos.findIndex(video => video.id === nextVideo.id);
  if (state.currentIndex < 0) {
    state.videos = [nextVideo, ...state.videos];
    state.currentIndex = 0;
  }
  state.recommendPanel = null;
  addToHistory(nextVideo);
  render();
  document.querySelector(`[data-video-id="${nextVideo.id}"]`)?.play?.().catch(() => {});
}

function navigateDetail(direction) {
  if (state.view !== 'detail') {
    return;
  }
  const now = Date.now();
  if (navigateDetail.lastRun && now - navigateDetail.lastRun < 520) {
    return;
  }
  navigateDetail.lastRun = now;
  const videos = allKnownVideos();
  const currentIndex = Math.max(0, videos.findIndex(video => video.id === state.detailVideoId));
  const nextIndex = (currentIndex + direction + videos.length) % videos.length;
  const nextVideo = videos[nextIndex];
  if (!nextVideo) {
    return;
  }
  if (!state.videos.some(video => video.id === nextVideo.id)) {
    state.videos = [nextVideo, ...state.videos];
  }
  state.currentIndex = state.videos.findIndex(video => video.id === nextVideo.id);
  state.detailVideoId = nextVideo.id;
  addToHistory(nextVideo);
  render();
  loadComments(nextVideo.id);
  document.querySelector(`[data-video-id="${nextVideo.id}"]`)?.play?.().catch(() => {});
}

async function interact(action, button = null) {
  if (!isLoggedIn()) {
    state.showLogin = true;
    showToast('请先登录');
    return;
  }
  const video = state.view === 'detail' ? detailVideo() : currentVideo();
  const userId = state.auth.userId;
  button?.setAttribute('disabled', 'true');
  const result = await api(`/videos/${video.id}/${action}?userId=${encodeURIComponent(userId)}`, { method: 'POST' }, null);
  if (action === 'like') {
    const liked = isVideoLiked(video.id);
    const nextLiked = typeof result?.liked === 'boolean' ? result.liked : !liked;
    const likes = Number.isFinite(Number(result?.likes))
      ? Number(result.likes)
      : Math.max(0, Number(video.likes || 0) + (nextLiked ? 1 : -1));
    const nextVideo = { ...video, likes };
    state.library.liked = nextLiked
      ? upsertVideo(state.library.liked || [], nextVideo)
      : (state.library.liked || []).filter(item => item.id !== video.id);
    syncVideoEverywhere(video.id, { likes });
  }
  if (action === 'collect') {
    const collected = isVideoCollected(video.id);
    const nextCollected = typeof result?.collected === 'boolean' ? result.collected : !collected;
    const nextVideo = { ...video, collected: nextCollected };
    state.library.collected = nextCollected
      ? upsertVideo(state.library.collected || [], nextVideo)
      : (state.library.collected || []).filter(item => item.id !== video.id);
    syncVideoEverywhere(video.id, { collected: nextCollected });
  }
  if (action === 'later') {
    const saved = isVideoInWatchLater(video.id);
    const nextSaved = typeof result?.watchLater === 'boolean' ? result.watchLater : !saved;
    const nextVideo = { ...video, watchLater: nextSaved };
    state.library.watchLater = nextSaved
      ? upsertVideo(state.library.watchLater || [], nextVideo)
      : (state.library.watchLater || []).filter(item => item.id !== video.id);
    syncVideoEverywhere(video.id, { watchLater: nextSaved });
    writeJson(watchLaterStorageKey(), state.library.watchLater);
  }
  if (action === 'share') {
    const shares = Number.isFinite(Number(result?.shares))
      ? Number(result.shares)
      : Number(video.shares || 0) + 1;
    applyVideoShares(video.id, shares);
    const copied = await copyShareText(shareTextForVideo(video, result));
    button?.removeAttribute('disabled');
    showToast(copied ? '已复制作品标题和链接' : '分享数已更新，复制失败');
    render();
    return;
  }
  if (action !== 'share') {
    state.library = {
      liked: uniqueVideos(state.library.liked || []),
      collected: uniqueVideos(state.library.collected || []),
      watchLater: uniqueVideos(state.library.watchLater || [])
    };
    writeJson(libraryStorageKey(), state.library);
  }
  const status = action === 'like'
    ? (isVideoLiked(video.id) ? '已点赞' : '已取消点赞')
    : action === 'collect'
      ? (isVideoCollected(video.id) ? '已收藏' : '已取消收藏')
      : '分享成功';
  button?.removeAttribute('disabled');
  if (action === 'like' || action === 'collect' || action === 'later') {
    updateActionButtons(video.id);
    return;
  }
  showToast(status);
  render();
}

function upsertVideo(list, video) {
  return [video, ...list.filter(item => item.id !== video.id)];
}

async function uploadVideo(event) {
  event.preventDefault();
  if (!isLoggedIn()) {
    state.showLogin = true;
    render();
    return;
  }

  const form = event.currentTarget;
  const data = new FormData(form);
  data.append('userId', state.auth.userId || state.user.id || 'u10001');
  const category = data.get('category') || '生活vlog';
  const tags = parseVideoTags(data.get('tags'), category);
  data.set('videoType', category);
  data.set('tags', tags.join(','));
  const file = data.get('file');
  if (!file || !file.name) {
    state.uploadStatus = '请先选择一个视频文件。';
    render();
    return;
  }

  state.uploadStatus = '正在上传视频，完成后会从后端刷新作品列表。';
  render();

  const result = await api('/uploads/video', { method: 'POST', body: data }, null);
  if (!result) {
    state.uploadStatus = state.lastApiError || '上传失败，请检查后端服务和对象存储。';
    render();
    return;
  }

  await reloadVideoData();
  const uploadedIndex = state.videos.findIndex(video => video.id === result.videoId);
  state.currentIndex = uploadedIndex >= 0 ? uploadedIndex : 0;
  state.view = 'profile';
  state.profileTab = 'works';
  state.profileWorkFilter = result.visibility === 'private' ? 'private' : 'public';
  state.activePanel = null;
  state.uploadStatus = `上传成功：${result.originalFilename || file.name}`;
  showToast('作品已从后端刷新');
  render();
}

function createVideoCover(file) {
  return new Promise(resolve => {
    const video = document.createElement('video');
    const url = URL.createObjectURL(file);
    let done = false;
    video.muted = true;
    video.playsInline = true;
    video.preload = 'auto';
    video.src = url;

    const finish = value => {
      if (done) {
        return;
      }
      done = true;
      URL.revokeObjectURL(url);
      resolve(value);
    };

    video.addEventListener('loadeddata', () => {
      try {
        const canvas = document.createElement('canvas');
        canvas.width = video.videoWidth || 640;
        canvas.height = video.videoHeight || 360;
        canvas.getContext('2d').drawImage(video, 0, 0, canvas.width, canvas.height);
        finish(canvas.toDataURL('image/jpeg', 0.82));
      } catch {
        finish('');
      }
    }, { once: true });

    video.addEventListener('error', () => finish(''), { once: true });
    window.setTimeout(() => finish(''), 3000);
  });
}

async function uploadAvatar(event) {
  const file = event.currentTarget.files?.[0];
  if (!file) {
    return;
  }
  if (!isLoggedIn()) {
    state.showLogin = true;
    render();
    return;
  }

  const data = new FormData();
  data.append('file', file);
  data.append('userId', state.auth.userId || state.user.id || 'u10001');
  const result = await api('/uploads/avatar', { method: 'POST', body: data }, null);
  const avatar = result?.avatar ? cacheSafeImageUrl(result.avatar) : URL.createObjectURL(file);
  state.user = { ...state.user, avatar };
  state.myWorks = state.myWorks.map(video => ({ ...video, authorAvatar: avatar }));
  state.videos = state.videos.map(video => video.author === state.user.nickname ? { ...video, authorAvatar: avatar } : video);
  writeJson(USER_KEY, state.user);
  writeJson(userStorageKey(), state.user);
  writeJson(userStorageKeyByAccount(state.user.account), state.user);
  showToast(result ? '头像上传成功' : '后端暂未连接，已使用本地头像预览');
  render();
}

async function togglePrivacy(videoId) {
  if (!isLoggedIn()) {
    state.showLogin = true;
    render();
    return;
  }
  const current = state.myWorks.find(video => video.id === videoId);
  if (!current) {
    return;
  }
  const nextPrivate = current.visibility !== 'private';
  const result = await api(`/videos/${encodeURIComponent(videoId)}/visibility?userId=${encodeURIComponent(state.auth.userId)}&private=${nextPrivate}`, {
    method: 'POST'
  }, null);
  if (!result) {
    showToast(state.lastApiError || '更新作品可见性失败');
    return;
  }
  await reloadVideoData();
  showToast(result.visibility === 'private' ? '已设为私密' : '已设为公开');
  render();
}

async function saveProfile(event) {
  event.preventDefault();
  const data = new FormData(event.currentTarget);
  const previousName = state.user.nickname;
  const account = state.user.account || state.auth?.account || '';
  const currentPassword = data.get('currentPassword') || '';
  const newPassword = data.get('newPassword') || '';
  const confirmNewPassword = data.get('confirmNewPassword') || '';
  if (newPassword || confirmNewPassword) {
    if (newPassword.length < 6) {
      showToast('新密码至少 6 位');
      return;
    }
    if (newPassword !== confirmNewPassword) {
      showToast('两次输入的新密码不一致');
      return;
    }
  }
  const payload = {
    nickname: data.get('nickname')?.trim() || state.user.nickname,
    douyinId: data.get('douyinId')?.trim() || state.user.douyinId,
    bio: data.get('bio')?.trim() || state.user.bio,
    location: data.get('location')?.trim() || state.user.location,
    age: data.get('age')?.trim() || state.user.age,
    tags: data.getAll('tags').map(tag => String(tag).trim()).filter(Boolean),
    currentPassword,
    newPassword
  };
  const result = isLoggedIn()
    ? await api(`/users/${encodeURIComponent(state.auth.userId)}/profile`, {
        method: 'PUT',
        body: JSON.stringify(payload)
      }, null)
    : null;
  if (isLoggedIn() && !result) {
    showToast(state.lastApiError || '资料保存失败，请检查后端服务');
    return;
  }
  state.user = {
    ...state.user,
    account,
    nickname: result?.nickname || payload.nickname,
    douyinId: result?.douyinId || payload.douyinId,
    bio: result?.bio || payload.bio,
    location: result?.location || payload.location,
    age: result?.age || payload.age,
    tags: Array.isArray(result?.tags) ? result.tags : payload.tags,
    avatar: result?.avatar || state.user.avatar,
    followers: result?.followers ?? state.user.followers,
    following: result?.following ?? state.user.following,
    likes: result?.likes ?? state.user.likes
  };
  state.auth = {
    ...(state.auth || {}),
    account
  };
  state.myWorks = state.myWorks.map(video => video.author === previousName
    ? { ...video, author: state.user.nickname, authorAvatar: state.user.avatar }
    : video);
  state.videos = state.videos.map(video => video.author === previousName
    ? { ...video, author: state.user.nickname, authorAvatar: state.user.avatar }
    : video);
  state.library = {
    liked: (state.library.liked || []).map(video => video.author === previousName
      ? { ...video, author: state.user.nickname, authorAvatar: state.user.avatar }
      : video),
    collected: (state.library.collected || []).map(video => video.author === previousName
      ? { ...video, author: state.user.nickname, authorAvatar: state.user.avatar }
      : video),
    watchLater: (state.library.watchLater || []).map(video => video.author === previousName
      ? { ...video, author: state.user.nickname, authorAvatar: state.user.avatar }
      : video)
  };
  state.history = (state.history || []).map(video => video.author === previousName
    ? { ...video, author: state.user.nickname, authorAvatar: state.user.avatar }
    : video);
  writeJson(AUTH_KEY, state.auth);
  writeJson(USER_KEY, state.user);
  writeJson(userStorageKey(), state.user);
  writeJson(userStorageKeyByAccount(state.user.account), state.user);
  writeJson(libraryStorageKey(), state.library);
  writeJson(historyStorageKey(), state.history);
  writeJson(watchLaterStorageKey(), state.library.watchLater || []);
  if (newPassword) {
    writeJson(passwordStorageKey(), newPassword);
    writeJson(passwordStorageKeyByAccount(account), newPassword);
  }
  state.editingProfile = false;
  showToast(newPassword ? '资料和密码已更新' : '资料已更新');
  render();
}

async function sendLoginCode(event) {
  if (loginCodeCooldownRemainingMs() > 0) {
    updateLoginCodeButtons();
    return;
  }
  const form = event.currentTarget.closest('form');
  const account = new FormData(form).get('account')?.trim();
  state.loginDraftAccount = account || state.loginDraftAccount;
  if (!account || !account.includes('@')) {
    showToast('请输入可接收验证码的邮箱');
    return;
  }
  startLoginCodeCooldown();
  const result = await api('/auth/code/send', {
    method: 'POST',
    body: JSON.stringify({ account })
  }, null);
  if (result) {
    showToast('验证码已发送，请查看邮箱');
    return;
  }
  if (isAccountNotFoundError()) {
    state.loginMode = 'register';
    showToast('账号不存在，请先注册');
    render();
    return;
  }
  showToast('验证码发送失败，请检查邮箱或后端服务');
}

function isAccountNotFoundError() {
  return /account not found|user not found|账号不存在/i.test(state.lastApiError || '');
}

async function submitLogin(event) {
  event.preventDefault();
  const form = new FormData(event.currentTarget);
  const account = form.get('account')?.trim() || '';
  const password = form.get('password') || '';
  const nickname = form.get('nickname')?.trim() || '';
  const confirmPassword = form.get('confirmPassword') || '';
  state.loginDraftAccount = account || state.loginDraftAccount;
  if (!account) {
    showToast('请输入邮箱');
    return;
  }
  if (!account.includes('@')) {
    showToast('请输入有效邮箱');
    return;
  }
  if (state.loginMode !== 'code' && password.length < 6) {
    showToast('密码至少 6 位');
    return;
  }
  if (state.loginMode === 'register' && !nickname) {
    showToast('请输入昵称');
    return;
  }
  if (state.loginMode === 'register' && password !== confirmPassword) {
    showToast('两次输入的密码不一致');
    return;
  }
  if (state.loginMode === 'code') {
    const code = form.get('code')?.trim();
    if (!code) {
      showToast('请输入邮箱验证码');
      return;
    }
  }

  const path = state.loginMode === 'code'
    ? '/auth/code/login'
    : state.loginMode === 'password'
      ? '/auth/login'
      : '/auth/register';
  const payload = state.loginMode === 'code'
    ? { account, code: form.get('code')?.trim() }
    : state.loginMode === 'password'
      ? { account, password }
      : { account, password, nickname };
  const result = await api(path, { method: 'POST', body: JSON.stringify(payload) }, null);
  if (!result) {
    if (isAccountNotFoundError() && state.loginMode !== 'register') {
      state.loginMode = 'register';
      showToast('账号不存在，请先注册');
      render();
      return;
    }
    const fallbackMessage = state.loginMode === 'register' ? '注册失败，请检查账号信息' : '登录失败，请检查账号或密码';
    showToast(state.lastApiError || fallbackMessage);
    return;
  }

  const nextAuth = {
    token: result?.token || `demo-token-${Date.now()}`,
    account,
    userId: result?.userId || state.user.id
  };
  const savedUser = readJson(userStorageKey(nextAuth), null);
  const savedAccountUser = readJson(userStorageKeyByAccount(account), null);
  const serverUser = {
    ...state.user,
    id: nextAuth.userId,
    account,
    nickname: result?.nickname || nickname || state.user.nickname,
    avatar: result?.avatar || avatarUrl(result?.nickname || nickname || account),
    bio: result?.bio || '记录我的视频、推荐和生活片段。',
    douyinId: result?.douyinId || account,
    location: result?.location || '未设置',
    age: result?.age || '未设置',
    followers: result?.followers ?? 0,
    following: result?.following ?? 0,
    likes: result?.likes ?? 0
  };
  state.auth = nextAuth;
  state.user = {
    ...(savedUser || savedAccountUser || {}),
    ...serverUser,
    id: nextAuth.userId,
    account
  };
  writeJson(AUTH_KEY, state.auth);
  writeJson(USER_KEY, state.user);
  writeJson(userStorageKey(), state.user);
  writeJson(userStorageKeyByAccount(state.user.account), state.user);
  if (state.loginMode === 'register' && password) {
    writeJson(passwordStorageKey(), password);
    writeJson(passwordStorageKeyByAccount(account), password);
  }
  await reloadVideoData(state.auth);
  const backendLibrary = await api(`/users/${encodeURIComponent(state.auth.userId)}/library`, {}, null);
  state.library = cleanLibrary(backendLibrary || readJson(libraryStorageKey(), null));
  state.history = uniqueVideos(backendLibrary?.history || readJson(historyStorageKey(), []));
  state.readNotifications = readJson(notificationReadStorageKey(), []);
  if (!state.library.watchLater?.length) {
    state.library.watchLater = uniqueVideos(readJson(watchLaterStorageKey(), []));
  }
  await loadDirectMessages();
  state.showLogin = false;
  state.loginDraftAccount = '';
  state.view = 'profile';
  showToast(state.loginMode === 'register' ? '注册成功' : '登录成功');
}

function logout() {
  localStorage.removeItem(AUTH_KEY);
  localStorage.removeItem(USER_KEY);
  state.auth = null;
  state.user = fallbackUser;
  state.myWorks = [];
  state.history = [];
  state.library = {
    liked: [],
    collected: []
  };
  state.directMessages = [];
  state.readNotifications = readJson(notificationReadStorageKey(), []);
  state.activeChatId = null;
  state.activeChatUser = null;
  state.activeChatMessages = [];
  state.profileTab = 'works';
  state.profileWorkFilter = 'public';
  state.view = 'home';
  state.activePanel = null;
  showToast('已退出登录');
}

loadInitialData();
