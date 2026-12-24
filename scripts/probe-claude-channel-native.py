#!/usr/bin/env python3
"""Real Claude Code gated-channel probe with no external network/model.
Run inside a fresh network namespace with loopback only. No personal profile.
This intentionally does not simulate or override vendor feature flags/auth.
"""
import argparse, contextlib, fcntl, http.server, json, os, pathlib, pty, re, secrets, select, signal, struct, subprocess, tempfile, threading, time, termios, uuid

class Fixture(http.server.BaseHTTPRequestHandler):
    def log_message(self, _format, *_args):
        pass
    def do_GET(self):
        print("fixture GET", self.path.split("?")[0], flush=True)
        self.send_error(404)
    def do_POST(self):
        body=self.rfile.read(int(self.headers.get("Content-Length","0")))
        print("fixture POST", self.path.split("?")[0], flush=True)
        if not self.path.startswith('/v1/messages'):
            self.send_error(404);return
        request=json.loads(body)
        data=json.dumps(request.get('messages',[]))
        tools=[x.get('name','') for x in request.get('tools',[]) if isinstance(x,dict)]
        pair=re.findall(r'pair_key=\\?"([a-f0-9]{64})', data)
        wake=re.findall(r'wake_key=\\?"([a-f0-9]{64})', data)
        latest=request.get('messages',[])[-1] if request.get('messages') else {}
        latest_data=json.dumps(latest)
        use=None
        if 'tool_result' not in latest_data:
            if pair and 'mcp__goosecab__pair' in tools: use={'name':'mcp__goosecab__pair','input':{'pair_key':pair[-1]}}
            elif wake and 'mcp__goosecab__reply' in tools: use={'name':'mcp__goosecab__reply','input':{'wake_key':wake[-1],'text':'fixture-'+wake[-1][0]}}
        model=request.get('model','claude-sonnet-4-6')
        block=dict(type='tool_use',id='toolu_'+uuid.uuid4().hex,**use) if use else {'type':'text','text':'Synthetic fixture answer.'}
        msg={'id':'msg_'+uuid.uuid4().hex,'type':'message','role':'assistant','model':model,'content':[],'stop_reason':None,'stop_sequence':None,'usage':{'input_tokens':10,'output_tokens':1}}
        if not request.get('stream'):
            msg['content']=[block];msg['stop_reason']='tool_use' if use else 'end_turn';payload=json.dumps(msg).encode();self.send_response(200);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(payload)));self.end_headers();self.wfile.write(payload);return
        self.send_response(200);self.send_header('Content-Type','text/event-stream');self.end_headers()
        def send(event,obj): self.wfile.write(('event: '+event+'\ndata: '+json.dumps({'type':event,**obj})+'\n\n').encode());self.wfile.flush()
        send('message_start',{'message':msg});start={**block};start['input' if use else 'text']={} if use else '';send('content_block_start',{'index':0,'content_block':start})
        send('content_block_delta',{'index':0,'delta':{'type':'input_json_delta','partial_json':json.dumps(block['input'])} if use else {'type':'text_delta','text':block['text']}})
        send('content_block_stop',{'index':0});send('message_delta',{'delta':{'stop_reason':'tool_use' if use else 'end_turn','stop_sequence':None},'usage':{'output_tokens':10}});send('message_stop',{})

ANSI=re.compile(rb'\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07]*(?:\x07|\x1b\\)')
class Session:
    def __init__(self,base,work,helper,binary,endpoint):
        self.id=str(uuid.uuid4());self.state=base/'channel';self.state.mkdir(mode=0o700);home=base/'home';home.mkdir(mode=0o700);conf=home/'.claude';conf.mkdir(mode=0o700)
        subprocess.run([helper,'prepare','--state',str(self.state),'--session',self.id],check=True)
        env={'HOME':str(home),'CLAUDE_CONFIG_DIR':str(conf),'PATH':'/usr/bin:/bin','TERM':'xterm-256color','LANG':'C.UTF-8','ANTHROPIC_API_KEY':'fixture-only-no-real-key','ANTHROPIC_BASE_URL':endpoint,'GOOSECAB_CLAUDE_EXECUTABLE':binary,'GOOSECAB_CLAUDE_CHANNEL_LAUNCH':secrets.token_hex(32),'DISABLE_TELEMETRY':'1','DISABLE_AUTOUPDATER':'1'}
        # The command line exactly matches the launcher policy verified by the bridge.
        argv=[binary,'--session-id',self.id,'--tools','','--setting-sources','','--mcp-config',str(self.state/'mcp.json'),'--settings',str(self.state/'settings.json'),'--strict-mcp-config','--disable-slash-commands','--dangerously-load-development-channels','server:goosecab','--permission-mode','dontAsk','--allowedTools','mcp__goosecab__pair,mcp__goosecab__reply']
        self.helper=helper;self.master,slave=pty.openpty();fcntl.ioctl(slave,termios.TIOCSWINSZ,struct.pack('HHHH',40,120,0,0));self.proc=subprocess.Popen(argv,cwd=work,env=env,stdin=slave,stdout=slave,stderr=slave,start_new_session=True);os.close(slave);self.screen=b'';self.actions=set()
    def pump(self,seconds):
        end=time.monotonic()+seconds
        while time.monotonic()<end:
            if select.select([self.master],[],[],.1)[0]:
                try:chunk=os.read(self.master,8192)
                except OSError:break
                if not chunk:break
                self.screen+=chunk
            recent=ANSI.sub(b'',self.screen[-50000:]).lower()
            # This is a disposable test workspace under a completely isolated HOME.
            if b'choose the text style' in recent and 'style' not in self.actions:self.actions.add('style');os.write(self.master,b'\r')
            if b'trust this folder' in recent and 'trust' not in self.actions:self.actions.add('trust');os.write(self.master,b'\r')
            if b'yes, i trust this folder' in recent and 'trust' not in self.actions:self.actions.add('trust');os.write(self.master,b'\r')
            if b'i am using this for local development' in recent and 'dev' not in self.actions:self.actions.add('dev');os.write(self.master,b'\r')
            if self.proc.poll() is not None:break
    def cmd(self,op,*more):return subprocess.run([self.helper,op,'--state',str(self.state),'--session',self.id,*more],capture_output=True,text=True,timeout=12)
    def close(self):
        if self.proc.poll() is None:
            with contextlib.suppress(ProcessLookupError):os.killpg(self.proc.pid,signal.SIGTERM)
            with contextlib.suppress(subprocess.TimeoutExpired):self.proc.wait(timeout=3)
            if self.proc.poll() is None:
                with contextlib.suppress(ProcessLookupError):os.killpg(self.proc.pid,signal.SIGKILL)
        os.close(self.master)

def main():
    a=argparse.ArgumentParser();a.add_argument('--claude',required=True);a.add_argument('--helper',required=True);args=a.parse_args()
    # Refuse if any non-loopback interface exists, even when base_url is local.
    if {x['ifname'] for x in json.loads(subprocess.check_output(['ip','-j','link']))}!={'lo'}:raise SystemExit('refusing test without isolated network namespace')
    srv=http.server.ThreadingHTTPServer(('127.0.0.1',0),Fixture);threading.Thread(target=srv.serve_forever,daemon=True).start()
    with tempfile.TemporaryDirectory(prefix='gccc-') as tmp:
        root=pathlib.Path(tmp);w=root/'work';w.mkdir(mode=0o700);sessions=[]
        try:
            for i in ('a','b'):
                d=root/i;d.mkdir(mode=0o700);sessions.append(Session(d,w,args.helper,args.claude,f'http://127.0.0.1:{srv.server_port}'))
            for _ in range(12):
                for s in sessions:s.pump(.8)
                if all((s.state/'channel.sock').exists() for s in sessions):break
            for s in sessions:
                r=s.cmd('pair');print('session',s.id,'hook=',(s.state/'identity.json').exists(),'socket=',(s.state/'channel.sock').exists(),'pair=',r.returncode,r.stderr.strip(),flush=True)
            for _ in range(15):
                for s in sessions:s.pump(.5)
                if all(s.cmd('pair').returncode==0 for s in sessions):print('native pair confirmed in both exact sessions',flush=True);return 0
            for s in sessions:
                print('native screen tail (synthetic profile):',ANSI.sub(b'',s.screen[-5000:]).decode('utf-8','replace'),flush=True)
            print('BLOCKED: native development channel did not pair with synthetic provider; no external call or user session was attempted.',flush=True);return 1
        finally:
            for s in sessions:s.close()
            srv.shutdown()
if __name__=='__main__':raise SystemExit(main())
