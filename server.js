// server.js
const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const fs = require("fs");
const path = require("path");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

// serve static files from "public"
app.use(express.static(path.join(__dirname, "public")));

// simple persistent report log (appends JSON lines)
const REPORT_LOG = path.join(__dirname, "reports.log");

function logReport(obj) {
  fs.appendFile(REPORT_LOG, JSON.stringify(obj) + "\n", (err) => {
    if (err) console.error("Report write error", err);
  });
}

const waiting = []; // queue of socket ids waiting
const pairMap = new Map(); // socketId -> peerSocketId

io.on("connection", (socket) => {
  console.log("connected", socket.id);

  socket.on("find_match", () => {
    if (pairMap.has(socket.id)) return;
    // try to pair
    let otherId = null;
    while (waiting.length) {
      const candidate = waiting.shift();
      if (
        candidate !== socket.id &&
        !pairMap.has(candidate) &&
        io.sockets.sockets.get(candidate)
      ) {
        otherId = candidate;
        break;
      }
    }
    if (otherId) {
      pairMap.set(socket.id, otherId);
      pairMap.set(otherId, socket.id);
      // designate initiator (other was waiting first)
      io.to(socket.id).emit("matched", { initiator: false });
      io.to(otherId).emit("matched", { initiator: true });
      console.log(`paired ${socket.id} <-> ${otherId}`);
    } else {
      waiting.push(socket.id);
      socket.emit("waiting");
      console.log("queued", socket.id, "queue len", waiting.length);
    }
  });

  socket.on("offer", (sdp) => {
    const peer = pairMap.get(socket.id);
    if (peer) io.to(peer).emit("offer", sdp);
  });

  socket.on("answer", (sdp) => {
    const peer = pairMap.get(socket.id);
    if (peer) io.to(peer).emit("answer", sdp);
  });

  socket.on("ice-candidate", (cand) => {
    const peer = pairMap.get(socket.id);
    if (peer) io.to(peer).emit("ice-candidate", cand);
  });

  socket.on("next", () => {
    const peer = pairMap.get(socket.id);
    if (peer) {
      pairMap.delete(peer);
      pairMap.delete(socket.id);
      io.to(peer).emit("partner_left");
    }
    // remove duplicates then push
    let i;
    while ((i = waiting.indexOf(socket.id)) !== -1) waiting.splice(i, 1);
    waiting.push(socket.id);
    socket.emit("waiting");
    // attempt auto-pair
    if (waiting.length >= 2) {
      const a = waiting.shift();
      const b = waiting.shift();
      if (a && b && a !== b) {
        pairMap.set(a, b);
        pairMap.set(b, a);
        io.to(a).emit("matched", { initiator: true });
        io.to(b).emit("matched", { initiator: false });
      } else {
        if (a) waiting.unshift(a);
        if (b) waiting.unshift(b);
      }
    }
  });

  socket.on("report", (data) => {
    const entry = { time: new Date().toISOString(), reporter: socket.id, data };
    logReport(entry);
    socket.emit("reported_ack");
  });
  socket.on("chat_message", (msg) => {
    const peer = pairMap.get(socket.id); // get the paired partner
    if (peer) {
      io.to(peer).emit("chat_message", msg); // forward message to partner
    }
  });

  socket.on("disconnect", () => {
    console.log("disconnect", socket.id);
    // remove from waiting
    const idx = waiting.indexOf(socket.id);
    if (idx !== -1) waiting.splice(idx, 1);
    // notify peer
    const peer = pairMap.get(socket.id);
    if (peer) {
      pairMap.delete(peer);
      pairMap.delete(socket.id);
      io.to(peer).emit("partner_left");
    }
  });
});

const PORT = process.env.PORT || 5000;
server.listen(PORT, () => console.log("Server listening on", PORT));
