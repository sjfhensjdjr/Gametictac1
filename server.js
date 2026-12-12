import express from "express";
import http from "http";
import { Server } from "socket.io";
import { randomUUID } from "crypto";

const app = express();
const httpServer = http.createServer(app);
const io = new Server(httpServer, {
  cors: { origin: process.env.ALLOWED_ORIGIN || "*", methods: ["GET","POST"] },
  pingInterval: 10000,
  pingTimeout: 20000,
  maxHttpBufferSize: 1e5
});

const PORT = process.env.PORT || 3000;
const rooms = new Map();
const players = new Map();
const clean = (v, n=32) => String(v ?? "").replace(/[^\p{L}\p{N}_ -]/gu, "").trim().slice(0,n);
const roomCode = () => Math.random().toString(36).slice(2,8).toUpperCase();

app.get("/", (_req,res) => res.json({
  name: "TicTac Arena server",
  status: "online",
  rooms: [...rooms.values()].filter(r => r.players.size < 12).length,
  players: players.size
}));
app.get("/health", (_req,res) => res.json({ok:true, players:players.size, rooms:rooms.size}));

function roomInfo(room) {
  return { id:room.id, host:room.host, map:room.map, phase:room.phase,
    players:[...room.players.values()].map(p=>({id:p.id,name:p.name,color:p.color,kills:p.kills})) };
}
function leaveRoom(socket) {
  const p=players.get(socket.id);
  if (!p?.room) return;
  const room=rooms.get(p.room);
  if (room) {
    room.players.delete(socket.id);
    socket.to(room.id).emit("player:left", {id:socket.id});
    if (room.host===socket.id) room.host=room.players.keys().next().value || null;
    if (!room.players.size) rooms.delete(room.id);
    else io.to(room.id).emit("room:update", roomInfo(room));
  }
  socket.leave(p.room);
  p.room=null;
}
io.on("connection", socket => {
  const profileId = clean(socket.handshake.auth?.profileId,48) || randomUUID().slice(0,12);
  const player = {id:socket.id, profileId, name:"Игрок", color:"#7ce1d0", kills:0, room:null, lastMove:0};
  players.set(socket.id, player);
  socket.emit("server:ready",{socketId:socket.id,profileId,version:1});

  socket.on("profile:set", data => {
    player.name=clean(data?.name,14)||"Игрок";
    player.color=/^#[0-9a-f]{6}$/i.test(data?.color||"")?data.color:"#7ce1d0";
    socket.broadcast.emit("presence:update",{profileId:player.profileId,name:player.name,online:true});
  });

  socket.on("room:create", (data={}, ack=()=>{}) => {
    leaveRoom(socket);
    let id=clean(data.roomId,12).toUpperCase() || roomCode();
    if (rooms.has(id)) id=roomCode();
    const room={id,host:socket.id,map:Number.isInteger(data.map)?Math.max(0,Math.min(5,data.map)):0,
      phase:"lobby",players:new Map(),created:Date.now()};
    rooms.set(id,room); room.players.set(socket.id,player); player.room=id;
    socket.join(id); ack({ok:true,room:roomInfo(room)});
    io.emit("rooms:update",{rooms:[...rooms.values()].map(roomInfo)});
  });

  socket.on("room:join", (data={}, ack=()=>{}) => {
    const id=clean(data.roomId,12).toUpperCase(), room=rooms.get(id);
    if (!room) return ack({ok:false,error:"Комната не найдена"});
    if (room.players.size>=12) return ack({ok:false,error:"Комната заполнена"});
    leaveRoom(socket);
    room.players.set(socket.id,player); player.room=id; socket.join(id);
    socket.to(id).emit("player:joined",{id:socket.id,name:player.name,color:player.color});
    io.to(id).emit("room:update",roomInfo(room)); ack({ok:true,room:roomInfo(room)});
  });

  socket.on("room:list", ack=>ack?.([...rooms.values()].map(roomInfo)));
  socket.on("room:map", data=>{
    const room=rooms.get(player.room); if(!room||room.host!==socket.id||room.phase!=="lobby")return;
    room.map=Math.max(0,Math.min(5,Number(data?.map)||0));
    io.to(room.id).emit("room:update",roomInfo(room));
  });
  socket.on("match:start",()=>{
    const room=rooms.get(player.room); if(!room||room.host!==socket.id)return;
    room.phase="match"; io.to(room.id).emit("match:started",{map:room.map,startedAt:Date.now()});
  });
  socket.on("match:end",data=>{
    const room=rooms.get(player.room); if(!room||room.host!==socket.id)return;
    room.phase="lobby"; io.to(room.id).emit("match:ended",{winner:clean(data?.winner,24)});
  });

  socket.on("game:event", data=>{
    const room=rooms.get(player.room); if(!room||room.phase!=="match"||!data||typeof data!=="object")return;
    const type=data.type;
    if(type==="pos"){
      const now=Date.now(); if(now-player.lastMove<25)return; player.lastMove=now;
      const pos=Array.isArray(data.pos)?data.pos.slice(0,3).map(v=>Math.max(-100,Math.min(100,Number(v)||0))):null;
      if(!pos)return;
      socket.to(room.id).volatile.emit("game:event",{type:"pos",id:socket.id,pos,yaw:Number(data.yaw)||0});
    } else if(type==="chat"){
      const text=clean(data.text,100); if(text)io.to(room.id).emit("game:event",{type:"chat",id:socket.id,name:player.name,text});
    } else if(type==="shot"){
      const origin=Array.isArray(data.origin)?data.origin.slice(0,3).map(v=>Math.max(-100,Math.min(100,Number(v)||0))):null;
      const direction=Array.isArray(data.direction)?data.direction.slice(0,3).map(v=>Math.max(-1,Math.min(1,Number(v)||0))):null;
      if(origin&&direction)socket.to(room.id).emit("game:event",{type:"shot",id:socket.id,origin,direction});
    } else if(type==="kill"){
      player.kills=Math.min(9999,player.kills+1);
      io.to(room.id).emit("game:event",{type:"kill",id:socket.id,name:player.name,kills:player.kills});
      io.to(room.id).emit("room:update",roomInfo(room));
    }
  });

  socket.on("disconnect",()=>{leaveRoom(socket);players.delete(socket.id);});
});

setInterval(()=>{
  const snapshot=[...rooms.values()].map(roomInfo);
  io.emit("rooms:update",{rooms:snapshot});
},15000).unref();

httpServer.listen(PORT,()=>console.log(`TicTac Arena server listening on ${PORT}`));
