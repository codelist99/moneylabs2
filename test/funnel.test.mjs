import assert from 'node:assert/strict';
import test from 'node:test';
import {readFile} from 'node:fs/promises';
import {products} from '../lib/products.mjs';

test('MoneyLabs product prices and funnel progression remain intact',()=>{
  assert.deepEqual(Object.fromEntries(Object.entries(products).map(([id,p])=>[id,[p.amount,p.next]])),{
    front:[47,'/oto1'],oto1:[197,'/oto2'],oto1_downsell:[97,'/oto2'],oto2:[97,'/oto3'],oto2_downsell:[47,'/oto3'],
    oto3:[67,'/oto4'],oto3_downsell:[37,'/oto4'],oto4:[127,'/oto5'],oto4_downsell:[97,'/oto5'],
    oto5:[147,'/oto6'],oto5_downsell:[47,'/oto6'],oto6:[97,'/oto7'],oto6_downsell:[47,'/oto7'],
    oto7:[167,'/thankyou'],oto7_downsell:[67,'/thankyou']
  });
});

test('active checkout uses NMI hosted tokenization, not raw card inputs',async()=>{
  const [html,client,server]=await Promise.all([
    readFile(new URL('../public/checkout.html',import.meta.url),'utf8'),
    readFile(new URL('../public/checkout.js',import.meta.url),'utf8'),
    readFile(new URL('../server.mjs',import.meta.url),'utf8')
  ]);
  assert.match(html,/secure\.nmi\.com/);
  assert.match(html,/class="hosted"/);
  assert.doesNotMatch(html,/Accept\.js|autocomplete="cc-number"/);
  assert.match(client,/Collect\.js/);
  assert.match(client,/paymentToken:response\.token/);
  assert.match(server,/gateway:'nmi',publicKey:process\.env\.NMI_PUBLIC_KEY/);
  assert.match(server,/chargeToken\(\{product,paymentToken:input\.paymentToken/);
  assert.match(server,/url\.pathname==='\/member-login'/);
  assert.match(server,/url\.pathname==='\/dashboard'/);
});
