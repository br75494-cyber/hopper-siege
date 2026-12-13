// Hopper Siege online server: matchmaking + relays turns between two phones + trophy leaderboard
const http=require('http');const {WebSocketServer}=require('ws');
let pool=null;const mem=new Map(); // used when no database is connected
if(process.env.DATABASE_URL){const {Pool}=require('pg');pool=new Pool({connectionString:process.env.DATABASE_URL,ssl:process.env.DATABASE_URL.includes('render.com')?{rejectUnauthorized:false}:false});
  pool.query('CREATE TABLE IF NOT EXISTS players(id text PRIMARY KEY,name text,trophies int DEFAULT 0,wins int DEFAULT 0,online_wins int DEFAULT 0,updated timestamptz DEFAULT now())').catch(e=>console.error('db init',e.message));}
const cors=res=>{res.setHeader('Access-Control-Allow-Origin','*');res.setHeader('Cache-Control','no-store');};
let wss;
const srv=http.createServer(async(req,res)=>{cors(res);
  if(req.url.startsWith('/leaderboard')){let rows=[...mem.values()].sort((a,b)=>b.trophies-a.trophies).slice(0,50);if(pool){try{rows=(await pool.query('SELECT name,trophies,online_wins FROM players ORDER BY trophies DESC,updated ASC LIMIT 50')).rows;}catch(e){console.error(e.message);}}
    res.setHeader('Content-Type','application/json');res.end(JSON.stringify({rows,online:wss?wss.clients.size:0}));return;}
  const path=require('path'),fs=require('fs'),u=req.url.split('?')[0];
  const files={'/':['index.html','text/html; charset=utf-8'],'/index.html':['index.html','text/html; charset=utf-8'],'/android':['HopperSiege.apk','application/vnd.android.package-archive'],'/HopperSiege.apk':['HopperSiege.apk','application/vnd.android.package-archive']};
  const f=files[u];if(f){const fp=path.join(__dirname,'public',f[0]);fs.readFile(fp,(err,buf)=>{if(err){res.statusCode=404;res.end('Not found');return;}res.setHeader('Content-Type',f[1]);if(f[0].endsWith('.apk'))res.setHeader('Content-Disposition','attachment; filename="HopperSiege.apk"');res.end(buf);});return;}
  if(u==='/health'){res.setHeader('Content-Type','text/plain');res.end('Hopper Siege server is running. Players online: '+(wss?wss.clients.size:0));return;}
  res.statusCode=404;res.end('Not found');});
wss=new WebSocketServer({server:srv,maxPayload:256*1024});
let waiting=null;
const send=(ws,o)=>{if(ws&&ws.readyState===1)ws.send(JSON.stringify(o));};
async function save(ws,m){if(!ws.pid)return;mem.set(ws.pid,{name:ws.name||'Hopper',trophies:Math.max(0,m.trophies|0),online_wins:Math.max((mem.get(ws.pid)||{}).online_wins||0,m.onlineWins|0)});if(!pool)return;try{await pool.query('INSERT INTO players(id,name,trophies,wins,online_wins) VALUES($1,$2,$3,$4,$5) ON CONFLICT(id) DO UPDATE SET name=$2,trophies=$3,wins=$4,online_wins=GREATEST(players.online_wins,$5),updated=now()',[ws.pid,ws.name||'Hopper',Math.max(0,m.trophies|0),Math.max(0,m.wins|0),Math.max(0,m.onlineWins|0)]);}catch(e){console.error('save',e.message);}}
function unpair(ws,notify){const o=ws.opp;ws.opp=null;if(o){o.opp=null;if(notify)send(o,{t:'left'});}}
wss.on('connection',ws=>{ws.isAlive=true;ws.on('pong',()=>{ws.isAlive=true;});
  ws.on('message',raw=>{let m;try{m=JSON.parse(raw);}catch(e){return;}if(!m||typeof m.t!=='string')return;
    if(m.t==='hello'){ws.pid=String(m.id||'').slice(0,40);ws.name=String(m.name||'Hopper').replace(/[^\w \-]/g,'').slice(0,18)||'Hopper';ws.tro=m.trophies|0;save(ws,m);send(ws,{t:'hi',online:wss.clients.size});return;}
    if(m.t==='find'){ws.load=m.load;ws.tro=m.trophies|0;if(ws.opp)unpair(ws,true);
      if(waiting&&waiting!==ws&&waiting.readyState===1){const a=waiting,b=ws;waiting=null;a.opp=b;b.opp=a;const first=Math.random()<0.5,seed=(Math.random()*1e9)|0;
        send(a,{t:'start',opp:{name:b.name,trophies:b.tro,load:b.load},first,seed});send(b,{t:'start',opp:{name:a.name,trophies:a.tro,load:a.load},first:!first,seed});}
      else waiting=ws;return;}
    if(m.t==='cancel'){if(waiting===ws)waiting=null;return;}
    if(m.t==='result'){save(ws,m);unpair(ws,false);return;}
    if(m.t==='leave'){if(waiting===ws)waiting=null;unpair(ws,true);return;}
    if(m.t==='ping'){send(ws,{t:'pong'});return;}
    if((m.t==='shot'||m.t==='pass'||m.t==='state'||m.t==='emote')&&ws.opp)send(ws.opp,m);});
  ws.on('close',()=>{if(waiting===ws)waiting=null;unpair(ws,true);});});
setInterval(()=>{for(const ws of wss.clients){if(!ws.isAlive){ws.terminate();continue;}ws.isAlive=false;try{ws.ping();}catch(e){}}},25000);
srv.listen(process.env.PORT||10000,()=>console.log('Hopper Siege server listening'));
