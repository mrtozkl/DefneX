// Real password and TOTP sign-in through Keycloak. Only loopback sockets are exposed.
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const http = require('node:http');
const https = require('node:https');
const {once} = require('node:events');
const {setTimeout: sleep} = require('node:timers/promises');
const {execFileSync, spawn} = require('node:child_process');
const {chromium} = require('playwright-core');

if (process.env.DEFNEX_TEST_KEYCLOAK !== '1') throw Error('Set DEFNEX_TEST_KEYCLOAK=1');
const binary = fs.realpathSync(process.argv[2]);
const image = 'quay.io/keycloak/keycloak@sha256:fb31a59deb46f746f2aaa25adc5da39ceccac4fd22d36a519562b0bf02e8df20';
const docker = (...args) => execFileSync('docker', args, {
  encoding:'utf8', windowsHide:true, timeout:150000, stdio:'pipe'
}).trim();
const nonce = () => crypto.randomBytes(20).toString('hex');
const client = 'defnex';
const secret = nonce();
const password = nonce();

function otp(key) {
  const step = Buffer.alloc(8);
  step.writeBigUInt64BE(BigInt(Math.floor(Date.now()/30000)));
  const mac = crypto.createHmac('sha1', key).update(step).digest();
  return String((mac.readUInt32BE(mac.at(-1)&15)&0x7fffffff)%1000000).padStart(6,'0');
}

async function listen(server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return server.address().port;
}

async function check(tmp) {
  const generate = (...args) => execFileSync(process.env.DEFNEX_TEST_OPENSSL || 'openssl', args,
    {cwd:tmp,stdio:'pipe',windowsHide:true});
  generate('req','-x509','-newkey','rsa:2048','-nodes','-days','1','-subj','/CN=Test root',
    '-addext','basicConstraints=critical,CA:TRUE','-keyout','root.key','-out','ca.pem');
  generate('req','-newkey','rsa:2048','-nodes','-subj','/CN=127.0.0.1','-keyout','leaf.key','-out','req');
  fs.writeFileSync(path.join(tmp,'ext'),'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n');
  generate('x509','-req','-in','req','-CA','ca.pem','-CAkey','root.key','-CAcreateserial',
    '-days','1','-extfile','ext','-out','leaf.pem');
  const tls = {key:fs.readFileSync(path.join(tmp,'leaf.key')),cert:fs.readFileSync(path.join(tmp,'leaf.pem'))};
  const hosts=[];
  async function proxy(target) {
    const server = https.createServer(tls,(req,res)=>{
      const upstream=http.request({hostname:'127.0.0.1',port:target(),method:req.method,
        path:req.url, headers:{...req.headers, 'x-forwarded-proto':'https',
          'x-forwarded-port':String(server.address().port)}}, r=>{
        res.writeHead(r.statusCode,r.headers);
        r.pipe(res);
      });
      upstream.on('error',()=>res.writeHead(502).end());
      req.pipe(upstream);
    });
    hosts.push(server);
    return 'https://127.0.0.1:'+await listen(server);
  }
  const socket = http.createServer();
  const port = await listen(socket);
  await new Promise(resolve=>socket.close(resolve));
  let cid, app, browser, keycloakPort;
  try {
    const base = await proxy(()=>keycloakPort);
    const site = await proxy(()=>port);
    const issuer=base+'/realms/acceptance';
    const callback=site+'/api/auth/oidc/callback';
    const users = ['viewer','unassigned'].map(username=>({username,id:crypto.randomUUID(),key:nonce()}));
    const realm = {
      realm:'acceptance',enabled:true,sslRequired:'all',registrationAllowed:false,
      browserFlow:'require-otp',authenticatorConfig:[
        {alias:'mfa-reference',config:{'default.reference.value':'mfa'}}
      ],
      authenticationFlows:[{
        alias:'require-otp',providerId:'basic-flow',topLevel:true,builtIn:false,
        authenticationExecutions:[
          {authenticator:'auth-username-password-form',requirement:'REQUIRED',priority:10},
          {authenticator:'auth-otp-form',requirement:'REQUIRED',priority:20,authenticatorConfig:'mfa-reference'}
        ]
      }],
      clients:[{clientId:client,secret,enabled:true,publicClient:false,
        standardFlowEnabled:true,directAccessGrantsEnabled:false,
        redirectUris:[callback],attributes:{'pkce.code.challenge.method':'S256'},
        protocolMappers:[{name:'amr',protocol:'openid-connect',protocolMapper:'oidc-amr-mapper',
          config:{'id.token.claim':'true','access.token.claim':'true'}}]}],
      users:users.map(({username,id,key})=>({username,id,enabled:true,emailVerified:true,
        firstName:username,lastName:'Test',email:username+'@example.invalid',
        credentials:[{type:'password',value:password,temporary:false},
          {type:'otp',userLabel:'local',secretData:JSON.stringify({value:key}),
           credentialData:JSON.stringify({subType:'totp',digits:6,counter:0,algorithm:'HmacSHA1',period:30})}]}))
    };
    const file=path.join(tmp,'acceptance-realm.json');
    fs.writeFileSync(file,JSON.stringify(realm));
    cid=docker('run','-d','--pull=never','-p','127.0.0.1::8080','-v',
      file+':/opt/keycloak/data/import/acceptance-realm.json:ro',image,
      'start-dev','--import-realm','--hostname='+base,'--proxy-headers=xforwarded');
    assert.match(cid,/^[a-f0-9]{64}$/);
    const endpoint=docker('port',cid,'8080/tcp');
    assert.match(endpoint,/^127\.0\.0\.1:\d+$/);
    keycloakPort=Number(endpoint.split(':')[1]);
    const ready=async url=>new Promise(resolve=>{
      const req=https.get(url,{ca:fs.readFileSync(path.join(tmp,'ca.pem')),timeout:2000},res=>{
        res.resume();resolve(res.statusCode===200);
      });
      req.on('timeout',()=>req.destroy());
      req.on('error',()=>resolve(false));
    });
    for(let i=0;!(await ready(issuer+'/.well-known/openid-configuration'));i++){
      if(i===110||docker('inspect','--format','{{.State.Running}}',cid)!=='true'){
        throw Error('Keycloak startup failed '+docker('logs','--tail','6',cid).replaceAll(secret,'***').replaceAll(password,'***'));
      }
      await sleep(1000);
    }
    console.log('Keycloak realm ready');
    const env=Object.fromEntries(Object.entries(process.env).filter(([k])=>!k.startsWith('DEFNEX_')));
    Object.assign(env,{DEFNEX_OIDC_ISSUER:issuer,DEFNEX_OIDC_REDIRECT_URI:callback,
      DEFNEX_OIDC_CLIENT_ID:client,DEFNEX_OIDC_CLIENT_SECRET:secret,DEFNEX_OIDC_CA_FILE:path.join(tmp,'ca.pem'),
      DEFNEX_UI_ROLES:JSON.stringify({['oidc:'+users[0].id]:'viewer'}),NO_PROXY:'127.0.0.1'});
    app=spawn(binary,['ui','--bind','127.0.0.1:'+port],{cwd:tmp,env,windowsHide:true,stdio:'ignore'});
    for(let i=0;!(await ready(site+'/readyz'));i++){
      assert(app.exitCode===null&&i<60,'Panel startup failed');
      await sleep(300);
    }
    const pin=crypto.createHash('sha256').update(new crypto.X509Certificate(tls.cert).publicKey.export(
      {type:'spki',format:'der'})).digest('base64');
    browser=await chromium.launch({channel:'chrome',headless:true,args:['--ignore-certificate-errors-spki-list='+pin]});
    for(const user of users){
      const context=await browser.newContext();
      const page=await context.newPage();
      page.setDefaultTimeout(10000);
      await page.goto(site+'/api/auth/oidc/start');
      await page.locator('#username').fill(user.username);
      await page.locator('#password').fill(password);
      await page.locator('#kc-login').click();
      await page.locator('#otp').waitFor();
      assert(!(await context.cookies(site)).some(c=>c.name==='defnex_session'));
      if(user.username==='viewer'){
        await page.locator('#otp').fill('invalid');
        await page.locator('#kc-login').click();
        await page.locator('#otp').waitFor();
        assert(!(await context.cookies(site)).some(c=>c.name==='defnex_session'));
      }
      if(Date.now()%30000>27500)await sleep(2600);
      await page.locator('#otp').fill(otp(user.key));
      const callbackResponse=page.waitForResponse(r=>r.url().startsWith(callback+'?'));
      await page.locator('#kc-login').click();
      const reply=await callbackResponse;
      console.log(user.username,'callback',reply.status());
      if(user.username==='viewer'){
        assert.equal(reply.status(),303);
        await page.waitForURL(site+'/');
        const result=await page.evaluate(async()=>{
          const session=await (await fetch('/api/auth/session')).json();
          const code=async(url,method='GET')=>(await fetch(url,{method})).status;
          return [session.role,await code('/api/export/k8s'),await code('/api/auth/logout','POST'),
            await code('/api/workspace')];
        });
        assert.deepEqual(result,['viewer',403,200,401]);
      }else{
        assert.equal(reply.status(),401);
        assert(!(await context.cookies(site)).some(c=>c.name==='defnex_session'));
      }
      await context.close();
    }
    console.log('Keycloak, TOTP, viewer, unmapped identity, authorization and logout passed');
  } finally {
    if(browser)await browser.close();
    if(app&&app.exitCode===null)app.kill();
    for(const server of hosts){server.closeAllConnections();server.close();}
    if(cid&&/^[0-9a-f]{64}$/.test(cid))docker('rm','-fv',cid);
  }
}

const tmp=fs.mkdtempSync(path.join(os.tmpdir(),'defnex-keycloak-'));
check(tmp).catch(e=>{
  console.error(e.message.replace(/https?:\/\/\S+/g,'[url]').slice(0,550));
  process.exitCode=1;
}).finally(()=>fs.rmSync(tmp,{recursive:true,force:true}));
