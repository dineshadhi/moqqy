// Optional wordmark treatments for design review.
const style = new URLSearchParams(location.search).get("style");
if (style === "blue" || style === "mono") document.querySelector(".pitch").dataset.style = style;

// Preserve links to the former embedded demo.
if (location.hash === "#demo") location.replace("https://meet.moqqy.com/");

// Keep the current section highlighted during both scrolling and anchor jumps.
const sections = [...document.querySelectorAll("main > section[id]")];
const tabs = document.querySelectorAll('#nav a[href^="#"]');
const parentTab = { clock: "start", status: "api", interop: "api" };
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
