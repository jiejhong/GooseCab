#!/usr/bin/env python3
"""Disposable proof of the official same-host Claude inbox / stream-json path.
Only runs in a loopback-only Linux namespace. No real model or credentials.
The inbox user frame is sent only if the installed CLI's own debug hint
explicitly advertises that frame; no unauthenticated socket sends.
"""
import argparse, contextlib, http.server, json, os, pathlib, queue, re, secrets, shlex, signal, socket, stat, subprocess, sys, tempfile, threading, time, uuid

CALLS=[]; LOCK=threading.Lock()
class Fixture(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_): pass
    def do_GET(self): self.send_error(404)
    def do_POST(self):
        raw=self.rfile.read(int(self.headers.get('Content-Length','0')))
        if not self.path.startswith('/v1/messages'):
            self.send_error(404); return
        q=json.loads(raw); messages=json.dumps(q.get('messages',[])); nonce=re.findall(r'GC_PEER_NONCE_[a-f0-9]{32}',messages); boot=re.findall(r'GC_BOOT_[AB]',messages)
        answer='GC_FIXTURE_BOOT_'+(boot[-1][-1] if boot else 'X')
        if nonce: answer='GC_PEER_REPLY_'+nonce[-1][len('GC_PEER_NONCE_'):]
        with LOCK:CALLS.append({'boot':boot[-1] if boot else None,'peer':nonce[-1] if nonce else None})
        msg={'id':'msg_'+uuid.uuid4().hex,'type':'message','role':'assistant','model':q.get('model','claude-sonnet-4-6'),'content':[],'stop_reason':None,'stop_sequence':None,'usage':{'input_tokens':10,'output_tokens':1}}
        if not q.get('stream'):
            msg['content']=[{'type':'text','text':answer}];msg['stop_reason']='end_turn';data=json.dumps(msg).encode();self.send_response(200);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data);return
        self.send_response(200);self.send_header('Content-Type','text/event-stream');self.end_headers()
        def event(name, payload):self.wfile.write(('event: '+name+'\ndata: '+json.dumps({'type':name,**payload})+'\n\n').encode());self.wfile.flush()
        event('message_start',{'message':msg});event('content_block_start',{'index':0,'content_block':{'type':'text','text':''}});event('content_block_delta',{'index':0,'delta':{'type':'text_delta','text':answer}});event('content_block_stop',{'index':0});event('message_delta',{'delta':{'stop_reason':'end_turn','stop_sequence':None},'usage':{'output_tokens':10}});event('message_stop',{})

HOOK='''import json,os,sys
j=json.load(sys.stdin)
# This is only the per-session messaging token documented for the hook;
# no model auth settings are read or printed.
rec={"session":j.get("session_id"),"event":j.get("hook_event_name"),"socket":os.getenv("CLAUDE_CODE_MESSAGING_SOCKET"),"token":os.getenv("CLAUDE_CODE_MESSAGING_TOKEN")}
fd=os.open(sys.argv[1],os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
with os.fdopen(fd,"w") as f: json.dump(rec,f)
'''
class Session:
    def __init__(self,base,work,claude,url,label):
        self.label=label; self.id=str(uuid.uuid4());self.base=base;self.profile=base/'profile';self.home=base/'home';self.profile.mkdir(mode=0o700);self.home.mkdir(mode=0o700)
        self.hookrecord=base/'session.json';self.debug=base/'debug.log';hook=base/'hook.py';hook.write_text(HOOK);hook.chmod(0o600)
        config=base/'settings.json';config.write_text(json.dumps({'crossSessionInbound':'accept','permissions':{'deny':['SendMessage','ListAgents']},'hooks':{'SessionStart':[{'hooks':[{'type':'command','command':'/usr/bin/python3 '+shlex.quote(str(hook))+' '+shlex.quote(str(self.hookrecord))}]}]}}));config.chmod(0o600)
        mcp=base/'mcp.json';mcp.write_text('{"mcpServers":{}}');mcp.chmod(0o600)
        env={'HOME':str(self.home),'CLAUDE_CONFIG_DIR':str(self.profile),'PATH':'/usr/bin:/bin','TERM':'dumb','LANG':'C.UTF-8','ANTHROPIC_API_KEY':'fixture-only-not-real','ANTHROPIC_BASE_URL':url,'CLAUDE_CODE_DISABLE_FEATURE_FLAGS':'1','DISABLE_TELEMETRY':'1','DISABLE_AUTOUPDATER':'1','CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC':'1'}
        argv=[claude,'-p','--input-format','stream-json','--output-format','stream-json','--verbose','--replay-user-messages','--session-id',self.id,'--debug-file',str(self.debug),'--tools','','--setting-sources','','--settings',str(config),'--strict-mcp-config','--mcp-config',str(mcp),'--permission-mode','dontAsk','--disable-slash-commands']
        self.proc=subprocess.Popen(argv,cwd=work,env=env,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,start_new_session=True,bufsize=1)
        self.queue=queue.Queue();self.errors=[];self.events=[]
        def reader():
            for line in self.proc.stdout:
                try: self.queue.put(json.loads(line))
                except Exception: pass
        def errors():
            for line in self.proc.stderr:self.errors.append(line)
        threading.Thread(target=reader,daemon=True).start();threading.Thread(target=errors,daemon=True).start()
        self.request_id=str(uuid.uuid4());self.proc.stdin.write(json.dumps({'type':'user','uuid':self.request_id,'session_id':self.id,'message':{'role':'user','content':'GC_BOOT_'+label}})+'\n');self.proc.stdin.flush()
    def result(self,timeout=20):
        stop=time.monotonic()+timeout
        while time.monotonic()<stop:
            try: msg=self.queue.get(timeout=.2)
            except queue.Empty:
                if self.proc.poll() is not None:break
                continue
            self.events.append(msg)
            if msg.get('type')=='result':return msg
        raise RuntimeError('missing result from '+self.label+'; exit='+str(self.proc.poll())+'; stderr_tail='+''.join(self.errors[-3:]))
    def identity(self):
        if not self.hookrecord.exists():raise RuntimeError('official SessionStart hook produced no identity for '+self.label)
        rec=json.loads(self.hookrecord.read_text()); assert rec['session']==self.id and rec['event']=='SessionStart' and rec['socket'] and rec['token']
        p=pathlib.Path(rec['socket']); assert p.is_absolute() and not p.is_symlink(); sock=p.lstat(); assert stat.S_ISSOCK(sock.st_mode) and sock.st_uid==os.getuid() and stat.S_IMODE(sock.st_mode)==0o600
        assert p.parent.stat().st_uid==os.getuid() and stat.S_IMODE(p.parent.stat().st_mode)==0o700
        return rec
    def hint(self):
        if not self.debug.exists():return None
        for line in self.debug.read_text(errors='replace').splitlines():
            if 'Inject messages' in line and ('"type":"user"' in line or '"type": "user"' in line):return line
        return None
    def close(self):
        if self.proc.poll() is None:
            with contextlib.suppress(ProcessLookupError):os.killpg(self.proc.pid,signal.SIGTERM)
            with contextlib.suppress(subprocess.TimeoutExpired):self.proc.wait(timeout=3)
            if self.proc.poll() is None:
                with contextlib.suppress(ProcessLookupError):os.killpg(self.proc.pid,signal.SIGKILL)

def main():
    parser=argparse.ArgumentParser();parser.add_argument('--claude',required=True);a=parser.parse_args()
    if {x['ifname'] for x in json.loads(subprocess.check_output(['ip','-j','link']))}!={'lo'}:raise SystemExit('refusing test outside loopback-only net namespace')
    server=http.server.ThreadingHTTPServer(('127.0.0.1',0),Fixture);threading.Thread(target=server.serve_forever,daemon=True).start()
    with tempfile.TemporaryDirectory(prefix='gcp-') as temp:
        root=pathlib.Path(temp);work=root/'work';work.mkdir(mode=0o700);sessions=[]
        try:
            for lab in ('A','B'):
                d=root/lab;d.mkdir(mode=0o700);sessions.append(Session(d,work,a.claude,'http://127.0.0.1:'+str(server.server_port),lab))
            A,B=sessions
            for s in sessions:
                ready=s.result();print('bootstrap',s.label,'session=',ready.get('session_id')==s.id,'success=',not ready.get('is_error'), 'text=',ready.get('result'),flush=True)
                print('stream-json evidence',s.label, 'replayed exact user UUID',any(e.get('type')=='user' and e.get('uuid')==s.request_id and e.get('session_id')==s.id for e in s.events),'result UUID present',bool(ready.get('uuid')),flush=True)
                if ready.get('is_error') or ready.get('session_id')!=s.id:raise RuntimeError('bootstrap failed')
                rec=s.identity();print('hook identity',s.label,'native UUID verified; socket mode/owner verified; token present',flush=True)
            print('distinct native sockets',A.identity()['socket']!=B.identity()['socket'],flush=True)
            hint=A.hint()
            if not hint:
                # No reverse engineering or guessed wire frames. Show only
                # booleans/limited matching public debug hint, never a token.
                print('BLOCKED: no installed CLI debug hint documents message frame',flush=True);return 2
            print('installed CLI debug advertises user message frame (token omitted)',flush=True)
            key=secrets.token_hex(16);nonce='GC_PEER_NONCE_'+key;rec=A.identity();before=list(CALLS)
            with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as sock:
                sock.settimeout(4);sock.connect(rec['socket']);sock.sendall((json.dumps({'type':'auth','token':rec['token']})+'\n'+json.dumps({'type':'user','message':{'role':'user','content':'Only return marker '+nonce}})+'\n').encode());sock.shutdown(socket.SHUT_WR)
            result=A.result();print('peer reply',result.get('session_id')==A.id,result.get('result')=='GC_PEER_REPLY_'+key,'origin=',(result.get('origin') or {}).get('kind'),flush=True)
            time.sleep(1.5)
            if result.get('session_id')!=A.id or result.get('result')!='GC_PEER_REPLY_'+key:raise RuntimeError('wrong peer reply')
            with LOCK:new=CALLS[len(before):]
            if len(new)!=1 or new[0]['boot']!='GC_BOOT_A' or new[0]['peer']!=nonce:raise RuntimeError('wrong or duplicate targeted model delivery: '+str(new))
            while not B.queue.empty():
                ev=B.queue.get_nowait();print('other-session post-idle event kind',ev.get('type'),ev.get('subtype'),flush=True)
                if ev.get('type') in ('user','assistant','result') or (ev.get('origin') or {}).get('kind')=='peer':raise RuntimeError('other session received unexpected conversation event')
            print('PASS exact addressed native session, one peer auto-turn, same-ID result; other native session untouched',flush=True);return 0
        except Exception as exc:
            print('BLOCKED:',exc,flush=True)
            for s in sessions:
                print('session',s.label,'hook=',s.hookrecord.exists(),'debug=',s.debug.exists(),'process=',s.proc.poll(),flush=True)
            return 1
        finally:
            for s in sessions:s.close()
            server.shutdown()
if __name__=='__main__':raise SystemExit(main())
