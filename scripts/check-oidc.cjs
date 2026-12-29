// Disposable HTTPS identity provider and reverse proxy. Uses only Node and OpenSSL.
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const http = require('node:http');
const https = require('node:https');
const { once } = require('node:events');
const { setTimeout: sleep } = require('node:timers/promises');
const { execFileSync, spawn } = require('node:child_process');
const binary = fs.realpathSync(process.argv[2]);
const openssl = process.env.DEFNEX_TEST_OPENSSL || (process.platform === 'win32'
  ? path.join(process.env.ProgramFiles, 'Git/usr/bin/openssl.exe') : 'openssl');
const random = () => crypto.randomBytes(24).toString('hex');
const encode = data => Buffer.from(JSON.stringify(data)).toString('base64url');
const client = 'defnex';
const secret = random();
const flows = new Map();

async function listen(server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return server.address().port;
}

async function check(tmp) {
  const generate = (...args) => execFileSync(openssl, args, { cwd: tmp, stdio: 'pipe', windowsHide: true });
  generate('req','-x509','-newkey','rsa:2048','-nodes','-days','1','-subj','/CN=DefneX temporary root',
    '-addext','basicConstraints=critical,CA:TRUE','-keyout','ca.key','-out','ca.pem');
  generate('req','-newkey','rsa:2048','-nodes','-subj','/CN=127.0.0.1','-keyout','tls.key','-out','tls.csr');
  fs.writeFileSync(path.join(tmp,'server.ext'),'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n');
  generate('x509','-req','-in','tls.csr','-CA','ca.pem','-CAkey','ca.key','-CAcreateserial',
    '-days','1','-extfile','server.ext','-out','tls.pem');
  const file = name => fs.readFileSync(path.join(tmp,name));
  const tls = { key:file('tls.key'), cert:file('tls.pem') };
  const ca = file('ca.pem');
  const {publicKey, privateKey} = crypto.generateKeyPairSync('rsa', {modulusLength:2048});
  const jwk = {...publicKey.export({format:'jwk'}), kid:'test', use:'sig', alg:'RS256'};
  const issuerServer = https.createServer(tls);
  const proxy = https.createServer(tls);
  const issuer = 'https://127.0.0.1:' + await listen(issuerServer);
  const site = 'https://127.0.0.1:' + await listen(proxy);
  const callback = site+'/api/auth/oidc/callback';
  const probe = http.createServer();
  const port = await listen(probe);
  await new Promise(resolve => probe.close(resolve));
  const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('DEFNEX_')));
  Object.assign(env, {DEFNEX_OIDC_ISSUER:issuer, DEFNEX_OIDC_REDIRECT_URI:callback,
    DEFNEX_OIDC_CLIENT_ID:client, DEFNEX_OIDC_CLIENT_SECRET:secret,
    DEFNEX_UI_ROLES: JSON.stringify({'oidc:viewer':'viewer'}), NO_PROXY:'127.0.0.1'});
  const launch = settings => spawn(binary,['ui','--bind','127.0.0.1:'+port],{
    cwd:tmp,env:settings,stdio:['ignore','ignore','pipe'],windowsHide:true,timeout:60000});
  let scenario = 'viewer';
  issuerServer.on('request', async (req,res) => {
    const url = new URL(req.url,issuer);
    const json = value => {
      res.setHeader('Content-Type','application/json');
      res.end(JSON.stringify(value));
    };
    if (url.pathname === '/.well-known/openid-configuration') return json({issuer,
      authorization_endpoint:issuer+'/authorize',token_endpoint:issuer+'/token',jwks_uri:issuer+'/keys'});
    if (url.pathname === '/keys') return json({keys:[jwk]});
    if (url.pathname === '/authorize') {
      const params = Object.fromEntries(url.searchParams);
      assert.equal(params.client_id,client);
      assert.equal(params.redirect_uri,callback);
      assert.equal(params.code_challenge_method,'S256');
      const code = random();
      flows.set(code,{...params,scenario});
      const location = callback+'?'+new URLSearchParams({state:params.state,code,iss:issuer});
      return res.writeHead(302,{location}).end();
    }
    if (url.pathname === '/token') {
      assert.equal(req.method,'POST');
      assert(req.headers.authorization === 'Basic '+Buffer.from(client+':'+secret).toString('base64'));
      let raw='';
      for await (const chunk of req) raw+=chunk;
      const body = Object.fromEntries(new URLSearchParams(raw));
      const flow = flows.get(body.code);
      assert(flow && flows.delete(body.code));
      assert.equal(body.grant_type,'authorization_code');
      assert.equal(body.redirect_uri,callback);
      assert.equal(crypto.createHash('sha256').update(body.code_verifier).digest('base64url'),flow.code_challenge);
      const iat = Math.floor(Date.now()/1000);
      const claims = {iss:issuer, aud:client, iat, exp:iat+120,
        sub:flow.scenario==='unknown' ? 'no-role' : 'viewer',
        nonce:flow.scenario==='wrong-nonce' ? random() : flow.nonce,
        amr:flow.scenario==='password-only' ? ['pwd'] : ['pwd','mfa']};
      const content = encode({alg:'RS256',kid:jwk.kid})+'.'+encode(claims);
      const signature = crypto.sign('RSA-SHA256',Buffer.from(content),privateKey).toString('base64url');
      return json({id_token:content+'.'+signature});
    }
    res.writeHead(404).end();
  });
  proxy.on('request',(req,res) => {
    const upstream = http.request({hostname:'127.0.0.1',port,method:req.method,
      path:req.url,headers:req.headers},out => {
      res.writeHead(out.statusCode,out.headers);
      out.pipe(res);
    });
    upstream.on('error',()=>res.writeHead(502).end());
    req.pipe(upstream);
  });
  function request(url, cookie='', method='GET') {
    const target = new URL(url,site);
    assert([site,issuer].includes(target.origin));
    return new Promise((resolve,reject)=>{
      const req=https.request(target,{ca,method,headers:{cookie},agent:false},res=>{
        let data='';
        res.on('data',part=>data+=part);
        res.on('end',()=>resolve({status:res.statusCode,data,headers:res.headers}));
      });
      req.on('error',reject);
      req.setTimeout(9000,()=>req.destroy(new Error('fixture timeout')));
      req.end();
    });
  }
  let app;
  try {
    const untrusted = launch(env);
    let diagnostic = '';
    untrusted.stderr.on('data',data=>diagnostic+=data);
    const [status] = await once(untrusted,'close');
    assert(status && diagnostic.includes('cannot verify OIDC discovery settings'),
      'A private CA must not be trusted without configuration');
    app=launch({...env,DEFNEX_OIDC_CA_FILE:path.join(tmp,'ca.pem')});
    app.stderr.resume();
    for(let i=0;i<90;i++){
      assert.equal(app.exitCode,null);
      if((await request('/readyz')).status===200)break;
      await sleep(100);
    }
    assert.equal((await request('/')).headers.location,'/login');
    assert.equal((await request('/api/workspace')).status,401);
    for (scenario of ['password-only','wrong-nonce','unknown','viewer']) {
      const start=await request('/api/auth/oidc/start');
      assert.equal(start.status,303);
      const binding=start.headers['set-cookie'][0].split(';')[0];
      const auth=await request(start.headers.location);
      assert.equal(auth.status,302);
      const response=await request(auth.headers.location,binding);
      assert.equal((await request(auth.headers.location,binding)).status,401);
      if(scenario!=='viewer'){
        assert.equal(response.status,401);
        assert(!response.headers['set-cookie'].some(v=>v.startsWith('defnex_session=')));
        continue;
      }
      assert.equal(response.status,303);
      const session=response.headers['set-cookie'].find(v=>v.startsWith('defnex_session='));
      assert(session.includes('Secure') && session.includes('HttpOnly'));
      const cookie=session.split(';')[0];
      assert.equal((await request('/',cookie)).status,200);
      assert.equal(JSON.parse((await request('/api/auth/session',cookie)).data).role,'viewer');
      assert.equal((await request('/api/export/k8s',cookie)).status,403);
      assert.equal((await request('/api/auth/logout',cookie,'POST')).status,200);
      assert.equal((await request('/api/workspace',cookie)).status,401);
    }
    assert.equal(flows.size,0);
    console.log('HTTPS OIDC discovery, PKCE, MFA, role, nonce, callback replay and logout passed');
  } finally {
    if(app && app.exitCode===null) {app.kill();await once(app,'exit');}
    for(const server of [issuerServer,proxy]) {server.closeAllConnections();server.close();}
  }
}

const tmp = fs.mkdtempSync(path.join(os.tmpdir(),'defnex-oidc-'));
check(tmp).catch(err=>{console.error(err.message);process.exitCode=1;})
  .finally(()=>fs.rmSync(tmp,{recursive:true,force:true}));
