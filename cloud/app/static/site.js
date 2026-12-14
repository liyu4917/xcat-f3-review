/* XCAT 会员站 · 全站共享脚本：顶部栏、底部导航、登录态、工具函数 */
(function(){
  const TOKEN_KEY = 'xcat_token';
  const LEGACY_TOKEN_KEY = 'xcat_user_token'; // 会员中心/收益页旧版使用，双向兼容
  const USER_KEY = 'xcat_user';
  window.XCAT = {
    token: () => localStorage.getItem(TOKEN_KEY) || localStorage.getItem(LEGACY_TOKEN_KEY) || '',
    setToken: (t) => {
      if (t) { localStorage.setItem(TOKEN_KEY, t); localStorage.setItem(LEGACY_TOKEN_KEY, t); }
      else { localStorage.removeItem(TOKEN_KEY); localStorage.removeItem(LEGACY_TOKEN_KEY); }
    },
    user: () => { try { return JSON.parse(localStorage.getItem(USER_KEY)||'null'); } catch(e){ return null; } },
    setUser: (u) => u ? localStorage.setItem(USER_KEY, JSON.stringify(u)) : localStorage.removeItem(USER_KEY),
    logout: () => {
      localStorage.removeItem(TOKEN_KEY);
      localStorage.removeItem(LEGACY_TOKEN_KEY);
      localStorage.removeItem(USER_KEY);
    },
    authHeaders: () => {
      const t = window.XCAT.token();
      return t ? {'Authorization':'Bearer ' + t} : {};
    },
    api: async (path, opts) => {
      opts = opts || {};
      opts.headers = Object.assign({}, window.XCAT.authHeaders(), opts.headers||{});
      if (opts.json) { opts.body = JSON.stringify(opts.json); opts.headers['Content-Type']='application/json'; delete opts.json; }
      const r = await fetch(path, opts);
      let data = null;
      try { data = await r.json(); } catch(e){}
      if (r.status === 401) { window.XCAT.logout(); }
      return {status: r.status, ok: r.ok, data: data};
    },
    esc: (s) => String(s==null?'':s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])),
    money: (n) => Number(n||0).toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2}),
    nextUrl: (fallback) => {
      const n = new URLSearchParams(location.search).get('next');
      return n && n.charAt(0)==='/' && n.charAt(1)!=='/' ? n : (fallback || '/user');
    }
  };

  const NAV = [
    {key:'home',  label:'主页',   href:'/',        ic:'<path d="M3 11l9-8 9 8v9a1 1 0 01-1 1h-5v-6H9v6H4a1 1 0 01-1-1z"/>'},
    {key:'brokers',label:'经纪商', href:'/brokers', ic:'<path d="M4 21V6l8-3 8 3v15M9 21v-5h6v5M8 9h1m6 0h1M8 13h1m6 0h1"/>'},
    {key:'sources',label:'信号源', href:'/sources', ic:'<path d="M4 17l5-6 4 3 7-9M4 21h16"/>'},
    {key:'account',label:'账户',   href:'/account', ic:'<rect x="3" y="6" width="18" height="13" rx="2"/><path d="M3 10h18M16 14h2"/>'},
    {key:'me',     label:'我的',   href:'/user',    ic:'<circle cx="12" cy="8" r="4"/><path d="M4 21c0-4 3.6-7 8-7s8 3 8 7"/>'}
  ];

  function icon(ic){
    return '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round">'+ic+'</svg>';
  }

  // XCAT-Cross 官方 Logo（蓝底双猫），与桌面客户端同源，全站统一
  const LOGO_SVG = '<img class="logo-img" src="/static/xcat_logo.png?v=8" alt="XCAT">';

  window.renderTopbar = function(active){
    const u = window.XCAT.user();
    const badge = u ? '<span class="badge">'+(window.XCAT.roleBadge?window.XCAT.roleBadge():'会员')+'</span>' : '';
    const el = document.getElementById('topbar');
    if(!el) return;
    el.className = 'topbar';
    el.innerHTML =
      '<a href="/" class="brand"><span class="logo">'+LOGO_SVG+'</span><span>XCAT</span></a>'+
      '<div class="links">'+
        '<a href="/download">下载</a><a href="/help">帮助中心</a><a href="/user#service">客服</a>'+badge+
      '</div>';
  };

  window.renderDesktopNav = function(active){
    const el = document.getElementById('desktopnav');
    if(!el) return;
    el.className = 'desktopnav';
    const links = [
      {key:'home',label:'首页',href:'/'},
      {key:'brokers',label:'经纪商',href:'/brokers'},
      {key:'sources',label:'信号源',href:'/sources'},
      {key:'subscribe',label:'订阅套餐',href:'/subscribe'},
      {key:'account',label:'账户',href:'/account'},
      {key:'download',label:'软件下载',href:'/download'},
      {key:'market',label:'EA/交易系统',href:'/market'},
      {key:'me',label:'我的',href:'/user'}
    ];
    el.innerHTML = links.map(l=>'<a href="'+l.href+'" class="'+(l.key===active?'on':'')+'">'+l.label+'</a>').join('');
  };

  window.renderTabbar = function(active){
    const el = document.getElementById('tabbar');
    if(!el) return;
    el.className = 'tabbar';
    el.innerHTML = NAV.map(n=>
      '<a href="'+n.href+'" class="'+(n.key===active?'on':'')+'">'+icon(n.ic)+'<span>'+n.label+'</span></a>'
    ).join('');
  };

  // 身份徽章：代理 > VIP > 注册会员（本地粗判，精确以服务端为准）
  window.XCAT.roleBadge = function(){
    const u = window.XCAT.user();
    if(!u) return '会员';
    if(u.is_agent) return '代理';
    if(u.is_vip) return 'VIP';
    return '注册会员';
  };

  window.initShell = function(active){
    window.renderTopbar(active);
    window.renderDesktopNav(active);
    window.renderTabbar(active);
  };

  document.addEventListener('DOMContentLoaded', function(){
    const active = document.body.getAttribute('data-nav')||'';
    window.initShell(active);
  });
})();
