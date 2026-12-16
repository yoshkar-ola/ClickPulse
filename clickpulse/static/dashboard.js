const filters = document.querySelector("#filters");
const statusLine = document.querySelector("#status");
const chart = document.querySelector("#chart");
const chartAxis = document.querySelector("#chart-axis");
const topEvents = document.querySelector("#top");
const seed = document.querySelector("#seed");
const seedStatus = document.querySelector("#seed-status");
const total = document.querySelector("#total");
const users = document.querySelector("#users");
const numbers = new Intl.NumberFormat("ru");
const refreshInterval = 10_000;
let selection;
let activeRequest;
let renderedReport = false;

function render(report) {
  total.textContent = numbers.format(report.total_events);
  users.textContent = numbers.format(report.unique_users_estimate);

  const maximum = Math.max(1, ...report.series.map(point => point.count));
  const dateOptions = { day: "numeric", month: "short", timeZone: "UTC" };
  if (report.window !== "7d") Object.assign(dateOptions, { hour: "2-digit", minute: "2-digit" });
  const dates = new Intl.DateTimeFormat("ru", dateOptions);
  const labels = report.series.map(point => dates.format(new Date(point.timestamp)));
  chart.replaceChildren(...report.series.map((point, index) => {
    const bar = document.createElement("div");
    bar.className = "bar";
    bar.style.height = `${100 * point.count / maximum}%`;
    bar.toggleAttribute("data-empty", point.count === 0);
    bar.title = `${labels[index]} UTC — ${numbers.format(point.count)}`;
    bar.setAttribute("role", "img");
    bar.setAttribute("aria-label", bar.title);
    return bar;
  }));
  chartAxis.replaceChildren(...[labels[0], labels.at(-1)].map(label => {
    const text = document.createElement("span");
    text.textContent = `${label} UTC`;
    return text;
  }));
  topEvents.replaceChildren(...report.top_events.map(event => {
    const row = document.createElement("tr");
    row.insertCell().textContent = event.name;
    row.insertCell().textContent = numbers.format(event.count);
    return row;
  }));
  if (!report.top_events.length) {
    const cell = topEvents.insertRow().insertCell();
    cell.colSpan = 2;
    cell.textContent = "За выбранный период событий нет";
  }
}

async function refresh() {
  activeRequest?.abort();
  const controller = new AbortController();
  activeRequest = controller;
  const { project, window } = selection;
  try {
    const response = await fetch(
      `/api/v1/projects/${encodeURIComponent(project)}/report?window=${window}`,
      { signal: AbortSignal.any([controller.signal, AbortSignal.timeout(15_000)]), cache: "no-store" },
    );
    if (!response.ok) throw new Error("Report unavailable");
    const report = await response.json();
    if (controller.signal.aborted) return;
    render(report);
    renderedReport = true;
    statusLine.textContent = `Проект ${project} · обновлено в ${new Date().toLocaleTimeString("ru")}`;
  } catch {
    if (controller.signal.aborted) return;
    statusLine.textContent = renderedReport
      ? `Проект ${project} · показан последний доступный отчёт. Повторим запрос автоматически.`
      : `Проект ${project} · отчёт недоступен. Повторим запрос автоматически.`;
  } finally {
    if (activeRequest === controller) activeRequest = undefined;
  }
}

function applyFilters() {
  const { project, window } = Object.fromEntries(new FormData(filters));
  if (project !== selection?.project || window !== selection?.window) {
    selection = { project, window };
    renderedReport = false;
    total.textContent = users.textContent = "—";
    chart.replaceChildren();
    chartAxis.replaceChildren();
    topEvents.replaceChildren();
  }
  statusLine.textContent = `Проект ${project} · загрузка отчёта…`;
  refresh();
}

filters.addEventListener("submit", event => {
  event.preventDefault();
  applyFilters();
});

seed.addEventListener("click", async () => {
  seed.disabled = true;
  seedStatus.textContent = "Отправка демособытий…";
  filters.elements.project.value = "demo";
  applyFilters();
  const now = Date.now();
  const names = ["page_view", "page_view", "button_click", "signup"];
  try {
    const eventCount = 48;
    const results = await Promise.allSettled(Array.from({ length: eventCount }, async (_, index) => {
      const response = await fetch("/api/v1/events", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        signal: AbortSignal.timeout(10_000),
        body: JSON.stringify({
          project: "demo",
          name: names[index % names.length],
          user_id: `visitor-${index % 13}`,
          path: index % 2 ? "/pricing" : "/",
          occurred_at: new Date(now - Math.random() ** 2 * 3500000).toISOString(),
        }),
      });
      if (!response.ok) throw new Error("Publish failed");
    }));
    const accepted = results.filter(result => result.status === "fulfilled").length;
    seedStatus.textContent = accepted
      ? `Принято ${accepted} из ${eventCount} демособытий. Они появятся после обработки.`
      : "Приём демособытий не подтверждён. Попробуйте ещё раз.";
  } finally {
    seed.disabled = false;
  }
});

applyFilters();
setInterval(() => { if (!activeRequest) refresh(); }, refreshInterval);
