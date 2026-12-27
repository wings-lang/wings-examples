import { connectLive } from "../../../../wings-live/client/live.ts"
import { applySnapshot, connectSse } from "../../../../wings-web/client/sse.ts"

const room = (document.currentScript as HTMLScriptElement).dataset.room
const path = `/rooms/${room}`

function updateMembers(html: string) {
  const list = applySnapshot("room-members", html, node => ({
    instance: Number(node.dataset.roomInstance), version: Number(node.dataset.roomVersion),
  }))
  if (list) document.getElementById("member-count")!.textContent = `Members (${list.dataset.total}/${list.dataset.capacity})`
}

function connectFragments() {
  const stream = connectSse(`${path}/events${location.search}`, "members", updateMembers)
  window.addEventListener("pagehide", () => stream.close(), { once: true })
  const status = document.getElementById("room-status")!
  const notices = new Map([
    ["joined", "Joined room"], ["left", "Left room"], ["full", "Room is full"],
    ["present", "Already a member"], ["absent", "Not in room"],
  ])
  for (const form of document.querySelectorAll<HTMLFormElement>("form[hx-post]")) {
    form.addEventListener("submit", async event => {
      if (event.defaultPrevented) return
      const body = new URLSearchParams()
      for (const [key, value] of new FormData(form)) {
        if (typeof value !== "string") return
        body.append(key, value)
      }
      event.preventDefault()
      if (status.ariaBusy === "true") return
      status.ariaBusy = "true"
      try {
        const response = await fetch(form.action + location.search, {
          method: "POST", body, headers: { "HX-Request": "true" }, mode: "same-origin", redirect: "error",
        })
        const outcome = response.headers.get("X-Room-Status") ?? ""
        const notice = notices.get(outcome)
        if (!response.ok || !notice) throw new Error("Unexpected room response")
        updateMembers(await response.text())
        const current = document.getElementById("room-members")!.dataset
        if (current.roomInstance !== response.headers.get("X-Room-Instance") || current.roomVersion !== response.headers.get("X-Room-Version")) return
        status.textContent = notice
        status.className = outcome === "full" ? "error" : "ok"
      } catch {
        status.textContent = "Could not confirm membership. Refresh before retrying."
        status.className = "error"
      } finally {
        status.ariaBusy = "false"
      }
    })
  }
}

if (new URLSearchParams(location.search).get("mode") === "live" && window.WebSocket) {
  const protocol = location.protocol === "https:" ? "wss:" : "ws:"
  const clear = document.querySelector<HTMLButtonElement>("#clear-filter")!
  const filter = document.querySelector<HTMLInputElement>("#filter-form input")!
  const live = connectLive(`${protocol}//${location.host}${path}/live`, {
    onReady() {
      clear.hidden = false
      if (filter.value) live.send("set_filter", { filter: filter.value })
    },
  })
  clear.addEventListener("click", () => { filter.value = "" })
  window.addEventListener("pagehide", () => live.close(), { once: true })
} else if (window.EventSource) {
  connectFragments()
}
