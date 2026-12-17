// Small progressive touches for moqqy.com: the mobile menu, copy buttons,
// tabs, the header border once the page scrolls, and a gentle reveal as
// sections come into view. Every page works without it.
//
// Copyright the moqqy authors. Licensed under MIT OR Apache-2.0.

const root = document.documentElement;
root.classList.add("js");

// Mobile menu
const toggle = document.querySelector(".menu-toggle");
const nav = document.getElementById("nav");
if (toggle && nav) {
  const setOpen = (open) => {
    toggle.setAttribute("aria-expanded", String(open));
    nav.classList.toggle("open", open);
  };
  toggle.addEventListener("click", () => setOpen(toggle.getAttribute("aria-expanded") !== "true"));
  nav.addEventListener("click", (e) => {
    if (e.target.closest("a")) setOpen(false);
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && nav.classList.contains("open")) {
      setOpen(false);
      toggle.focus();
    }
  });
  matchMedia("(min-width: 861px)").addEventListener("change", (m) => m.matches && setOpen(false));
}

// Header border once scrolled
const header = document.querySelector(".site-header");
if (header) {
  const onScroll = () => header.classList.toggle("scrolled", scrollY > 8);
  addEventListener("scroll", onScroll, { passive: true });
  onScroll();
}

// Copy buttons: data-copy holds the text, or the visible code block is copied.
for (const button of document.querySelectorAll(".copy")) {
  button.addEventListener("click", async () => {
    let text = button.dataset.copy;
    if (!text) {
      const block = button.closest(".code");
      const pre = block && [...block.querySelectorAll("pre")].find((p) => !p.hidden);
      if (!pre) return;
      // Leave out the "$ " prompts, which are only decoration.
      const clone = pre.cloneNode(true);
      for (const p of clone.querySelectorAll(".p")) p.remove();
      text = clone.textContent;
    }
    try {
      if (navigator.clipboard) {
        await navigator.clipboard.writeText(text.trim());
      } else {
        // Private HTTP previews lack the secure-context Clipboard API.
        const field = document.createElement("textarea");
        field.value = text.trim();
        button.after(field);
        field.select();
        try {
          if (!document.execCommand("copy")) return;
        } finally {
          field.remove();
          button.focus();
        }
      }
    } catch {
      return;
    }
    button.classList.add("copied");
    clearTimeout(button.copyTimer);
    button.copyTimer = setTimeout(() => button.classList.remove("copied"), 1600);
  });
}

// Tabs: any [data-tabs] container with role="tab" buttons that name their
// panels in aria-controls. Arrow keys move between tabs.
for (const group of document.querySelectorAll("[data-tabs]")) {
  const tabs = [...group.querySelectorAll('[role="tab"]')]
    .filter((tab) => tab.closest("[data-tabs]") === group);
  const select = (tab) => {
    for (const t of tabs) {
      const on = t === tab;
      t.setAttribute("aria-selected", String(on));
      t.tabIndex = on ? 0 : -1;
      document.getElementById(t.getAttribute("aria-controls")).hidden = !on;
    }
  };
  tabs.forEach((tab, i) => {
    tab.addEventListener("click", () => select(tab));
    tab.addEventListener("keydown", (e) => {
      const step = { ArrowRight: 1, ArrowLeft: -1 }[e.key];
      if (!step) return;
      e.preventDefault();
      const next = tabs[(i + step + tabs.length) % tabs.length];
      select(next);
      next.focus();
    });
  });
}

// Reveal: only for blocks that start below the fold, so nothing on screen
// ever blinks out and back in.
const revealable = [...document.querySelectorAll("[data-reveal]")];
if (revealable.length && "IntersectionObserver" in window && !matchMedia("(prefers-reduced-motion: reduce)").matches) {
  const io = new IntersectionObserver(
    (entries) => {
      for (const e of entries) {
        if (e.isIntersecting) {
          e.target.classList.add("in");
          io.unobserve(e.target);
        }
      }
    },
    { rootMargin: "0px 0px -8% 0px", threshold: 0.08 },
  );
  for (const el of revealable) {
    if (el.getBoundingClientRect().top > innerHeight) {
      el.classList.add("reveal");
      io.observe(el);
    }
  }
}
