const $=id=>document.getElementById(id),query=new URLSearchParams(location.search),productId=query.get('product')||'front';
let config,processing=false;
const buttonText=()=>`Complete Secure Order — ${config?.product?.formatted||''}`;
const showError=message=>{processing=false;$('error').textContent=message;$('submit').disabled=false;$('submit').textContent=buttonText()};
const attribution=Object.fromEntries(['aid','tid','utm_source','utm_campaign'].map(key=>[key,query.get(key)||localStorage.getItem(`wc_${key}`)||'']));
const customerPayload=()=>({product:productId,website:$('website').value,first_name:$('firstName').value,last_name:$('lastName').value,email:$('email').value,phone:$('phone').value,address:$('address').value,city:$('city').value,state:$('state').value,zip:$('zip').value,country:'US',consent:$('consent').checked,landing_page:'/checkout',...attribution});

async function finishPayment(response){
  try{
    if(!response?.token)throw Error('Secure card token was not returned. Please try again.');
    const result=await fetch('/api/checkout',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({...customerPayload(),paymentToken:response.token})}),data=await result.json();
    if(!result.ok)throw Error(data.error||'Payment could not be completed');
    const separator=String(data.next).includes('?')?'&':'?';
    location.href=query.toString()?`${data.next}${separator}${query}`:data.next;
  }catch(cause){showError(cause.message)}
}

function submitPayment(event){
  event.preventDefault();
  if(processing)return;
  if(!config||!window.CollectJS)return showError('Secure checkout is still loading. Please try again.');
  if(!event.currentTarget.reportValidity())return;
  processing=true;$('error').textContent='';$('submit').disabled=true;$('submit').textContent='Securely processing…';
  CollectJS.startPaymentRequest();
}

function loadNmi(){
  const script=document.createElement('script');
  script.src='https://secure.nmi.com/token/Collect.js';
  script.dataset.tokenizationKey=config.publicKey;
  script.onload=()=>{
    CollectJS.configure({variant:'inline',styleSniffer:true,fields:{ccnumber:{selector:'#cardNumber',title:'Card Number',placeholder:'Card number'},ccexp:{selector:'#cardExpiration',title:'Expiration',placeholder:'MM / YY'},cvv:{selector:'#cardCvv',title:'CVV',placeholder:'CVV'}},callback:finishPayment});
    $('submit').disabled=false;$('submit').textContent=buttonText();
  };
  script.onerror=()=>showError('The secure payment form could not load. Please refresh and try again.');
  document.head.appendChild(script);
}

$('paymentForm').addEventListener('submit',submitPayment);
fetch(`/api/checkout/config?product=${encodeURIComponent(productId)}`).then(async response=>{const data=await response.json();if(!response.ok)throw Error(data.error);return data}).then(data=>{
  config=data;$('productName').textContent=data.product.name;$('productPrice').textContent=data.product.formatted;
  if(data.gateway!=='nmi'||!data.publicKey)throw Error('Secure checkout is not configured');
  loadNmi();
}).catch(cause=>showError(cause.message));
