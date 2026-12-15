// Optional wordmark treatments for design review.
const style = new URLSearchParams(location.search).get("style");
if (style === "blue" || style === "mono") document.querySelector(".pitch").dataset.style = style;

const $ = id => document.getElementById(id);

// The standalone watch page owns the controls and their IDs. Reuse them here
// without loading media modules or relay configuration on initial page load.
async function loadBroadcast() {
  const container = $("broadcast");
  try {
    const response = await fetch("/demo/");
    if (!response.ok) throw new Error(response.statusText);
    const page = new DOMParser().parseFromString(await response.text(), "text/html");
    const controls = page.querySelector(".demo-grid");
    if (!controls) throw new Error("Missing broadcast controls");
    container.replaceChildren(page.getElementById("support"), controls, page.querySelector(".demo-notes"));
    await import("/demo/demo.js");
  } catch {
    const link = document.createElement("a");
    link.href = "/demo/";
    link.textContent = "Open the standalone broadcast page";
    container.replaceChildren(link);
  }
}

const observer = new IntersectionObserver(([entry]) => {
  if (!entry.isIntersecting) return;
  observer.disconnect();
  loadBroadcast();
}, { rootMargin: "600px" });
observer.observe($("demo"));

// Keep the current section highlighted during both scrolling and anchor jumps.
const sections = [...document.querySelectorAll("main > section[id]")];
const tabs = document.querySelectorAll('#nav a[href^="#"]');
const parentTab = { status: "api", interop: "api" };
function highlightSection() {
  const active = sections.findLast(section => section.getBoundingClientRect().top <= 100);
  const id = parentTab[active?.id] ?? active?.id;
  for (const tab of tabs) {
    if (tab.hash === "#" + id) tab.setAttribute("aria-current", "location");
    else tab.removeAttribute("aria-current");
  }
}
addEventListener("scroll", highlightSection, { passive: true });
highlightSection();
