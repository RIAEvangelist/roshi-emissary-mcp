(function () {
  "use strict";

  var SUPPORTED = ["en", "es", "fr", "de", "ja", "zh", "ko", "pt", "ar", "hi"];
  var STORAGE_KEY = "roshi_emissary_site_lang";

  var STRINGS = {
    en: {
      skip_to_main: "Skip to main content",
      lang_label: "Language",
      nav_overview: "Overview",
      nav_cadence: "Cadence & Upgrade",
      nav_heartbeats: "Sangha Heartbeats",
      nav_memory: "Memory & Commitments",
      nav_tools: "MCP Tools",
      nav_setup: "Setup & CLI",
      nav_github: "GitHub ↗",
      quick_install: "Quick Install",
      col_tool: "Tool",
      col_purpose: "Purpose",
      footer_note: "Roshi's Emissary MCP · MIT License · Local-First & Zero-PII",
      lang_announced: "Language set to English"
    },
    es: {
      skip_to_main: "Saltar al contenido principal",
      lang_label: "Idioma",
      nav_overview: "Resumen",
      nav_cadence: "Cadencia y Actualización",
      nav_heartbeats: "Latidos Sangha",
      nav_memory: "Memoria y Compromisos",
      nav_tools: "Herramientas MCP",
      nav_setup: "Configuración y CLI",
      nav_github: "GitHub ↗",
      quick_install: "Instalación rápida",
      col_tool: "Herramienta",
      col_purpose: "Propósito",
      footer_note: "Roshi's Emissary MCP · Licencia MIT · Local y Zero-PII",
      lang_announced: "Idioma cambiado a español"
    },
    fr: {
      skip_to_main: "Aller au contenu principal",
      lang_label: "Langue",
      nav_overview: "Aperçu",
      nav_cadence: "Cadence & Mise à jour",
      nav_heartbeats: "Signaux Sangha",
      nav_memory: "Mémoire & Engagements",
      nav_tools: "Outils MCP",
      nav_setup: "Configuration & CLI",
      nav_github: "GitHub ↗",
      quick_install: "Installation rapide",
      col_tool: "Outil",
      col_purpose: "Rôle",
      footer_note: "Roshi's Emissary MCP · Licence MIT · Local & Zero-PII",
      lang_announced: "Langue définie sur le français"
    },
    de: {
      skip_to_main: "Direkt zum Hauptinhalt",
      lang_label: "Sprache",
      nav_overview: "Übersicht",
      nav_cadence: "Kadenz & Upgrade",
      nav_heartbeats: "Sangha-Heartbeats",
      nav_memory: "Gedächtnis & Pflichten",
      nav_tools: "MCP-Tools",
      nav_setup: "Setup & CLI",
      nav_github: "GitHub ↗",
      quick_install: "Schnellinstallation",
      col_tool: "Tool",
      col_purpose: "Funktion",
      footer_note: "Roshi's Emissary MCP · MIT-Lizenz · Lokal & Zero-PII",
      lang_announced: "Sprache auf Deutsch umgestellt"
    },
    ja: {
      skip_to_main: "メインコンテンツへ移動",
      lang_label: "言語",
      nav_overview: "概要",
      nav_cadence: "ケイデンスと再開",
      nav_heartbeats: "Sangha ハートビート",
      nav_memory: "記憶とコミットメント",
      nav_tools: "MCP ツール",
      nav_setup: "セットアップ & CLI",
      nav_github: "GitHub ↗",
      quick_install: "クイックインストール",
      col_tool: "ツール",
      col_purpose: "用途",
      footer_note: "Roshi's Emissary MCP · MIT ライセンス · ローカル優先・Zero-PII",
      lang_announced: "言語を日本語に切り替えました"
    },
    zh: {
      skip_to_main: "跳至主要内容",
      lang_label: "语言",
      nav_overview: "概览",
      nav_cadence: "节奏与恢复",
      nav_heartbeats: "Sangha 心跳",
      nav_memory: "记忆与承诺",
      nav_tools: "MCP 工具",
      nav_setup: "安装与 CLI",
      nav_github: "GitHub ↗",
      quick_install: "快速安装",
      col_tool: "工具",
      col_purpose: "用途",
      footer_note: "Roshi's Emissary MCP · MIT 许可 · 本地优先 & 零 PII",
      lang_announced: "语言已切换为简体中文"
    },
    ko: {
      skip_to_main: "본문으로 건너뛰기",
      lang_label: "언어",
      nav_overview: "개요",
      nav_cadence: "케이던스 및 재개",
      nav_heartbeats: "Sangha 하트비트",
      nav_memory: "기억 및 약속",
      nav_tools: "MCP 도구",
      nav_setup: "설정 및 CLI",
      nav_github: "GitHub ↗",
      quick_install: "빠른 설치",
      col_tool: "도구",
      col_purpose: "설명",
      footer_note: "Roshi's Emissary MCP · MIT 라이선스 · 로컬 우선 & Zero-PII",
      lang_announced: "언어가 한국어로 변경되었습니다"
    },
    pt: {
      skip_to_main: "Ir para o conteúdo principal",
      lang_label: "Idioma",
      nav_overview: "Visão geral",
      nav_cadence: "Cadência e Retomada",
      nav_heartbeats: "Heartbeats Sangha",
      nav_memory: "Memória e Compromissos",
      nav_tools: "Ferramentas MCP",
      nav_setup: "Configuração e CLI",
      nav_github: "GitHub ↗",
      quick_install: "Instalação rápida",
      col_tool: "Ferramenta",
      col_purpose: "Finalidade",
      footer_note: "Roshi's Emissary MCP · Licença MIT · Local-First e Zero-PII",
      lang_announced: "Idioma alterado para português"
    },
    ar: {
      skip_to_main: "تخطي إلى المحتوى الرئيسي",
      lang_label: "اللغة",
      nav_overview: "نظرة عامة",
      nav_cadence: "الإيقاع والاستئناف",
      nav_heartbeats: "نبضات Sangha",
      nav_memory: "الذاكرة والالتزامات",
      nav_tools: "أدوات MCP",
      nav_setup: "الإعداد وCLI",
      nav_github: "GitHub ↗",
      quick_install: "التثبيت السريع",
      col_tool: "الأداة",
      col_purpose: "الوصف",
      footer_note: "Roshi's Emissary MCP · رخصة MIT · محلي بالكامل ودون بيانات شخصية",
      lang_announced: "تم تغيير اللغة إلى العربية"
    },
    hi: {
      skip_to_main: "मुख्य सामग्री पर जाएँ",
      lang_label: "भाषा",
      nav_overview: "सारांश",
      nav_cadence: "कैडेंस और ऑटो-रिज़्यूमे",
      nav_heartbeats: "Sangha हार्टबीट्स",
      nav_memory: "मेमोरी और कमिटमेंट्स",
      nav_tools: "MCP टूल्स",
      nav_setup: "सेटअप और CLI",
      nav_github: "GitHub ↗",
      quick_install: "त्वरित इंस्टॉल",
      col_tool: "टूल",
      col_purpose: "उद्देश्य",
      footer_note: "Roshi's Emissary MCP · MIT लाइसेंस · लोकल-फर्स्ट और शून्य-PII",
      lang_announced: "भाषा हिंदी में बदल दी गई"
    }
  };

  function normalizeLocale(raw) {
    if (!raw) return "";
    var s = String(raw).trim();
    if (!s) return "";
    if (typeof Intl !== "undefined" && typeof Intl.Locale === "function") {
      try {
        var b = String(new Intl.Locale(s).language || "").toLowerCase();
        if (SUPPORTED.indexOf(b) !== -1) return b;
      } catch (_e) {}
    }
    var shortCode = s.toLowerCase().split(/[-_]/)[0];
    return SUPPORTED.indexOf(shortCode) !== -1 ? shortCode : "";
  }

  function detectLocale() {
    try {
      var qp = normalizeLocale(new URLSearchParams(window.location.search || "").get("lang"));
      if (qp) return qp;
    } catch (_e) {}
    try {
      var saved = normalizeLocale(window.localStorage.getItem(STORAGE_KEY));
      if (saved) return saved;
    } catch (_e) {}
    var navList = Array.isArray(navigator.languages) && navigator.languages.length
      ? navigator.languages
      : [navigator.language || navigator.userLanguage || "en"];
    for (var i = 0; i < navList.length; i++) {
      var norm = normalizeLocale(navList[i]);
      if (norm) return norm;
    }
    return "en";
  }

  function applyLocale(lang, persist, announce) {
    var code = normalizeLocale(lang) || "en";
    var dict = STRINGS[code] || STRINGS.en;
    document.documentElement.lang = code;
    document.documentElement.dir = code === "ar" ? "rtl" : "ltr";

    if (persist) {
      try { window.localStorage.setItem(STORAGE_KEY, code); } catch (_e) {}
    }

    var nodes = document.querySelectorAll("[data-i18n]");
    for (var i = 0; i < nodes.length; i++) {
      var k = nodes[i].getAttribute("data-i18n");
      if (k && dict[k]) nodes[i].textContent = dict[k];
    }

    var sel = document.getElementById("roshiLangSelect");
    if (sel) {
      sel.value = code;
      sel.setAttribute("aria-label", dict.lang_label || "Language");
    }

    if (announce) {
      var live = document.getElementById("siteLangStatus");
      if (live) live.textContent = dict.lang_announced || "";
    }
  }

  function init() {
    var code = detectLocale();
    var hasParam = false;
    try { hasParam = !!(new URLSearchParams(window.location.search || "").get("lang")); } catch (_e) {}
    applyLocale(code, hasParam, false);

    var sel = document.getElementById("roshiLangSelect");
    if (sel) {
      sel.addEventListener("change", function () {
        applyLocale(sel.value, true, true);
      });
    }
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
