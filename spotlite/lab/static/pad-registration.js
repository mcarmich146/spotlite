"use strict";

// Display registration for the staged 500 m, north-up PadPulse chips.
// All offsets are fractions of the footprint, positive right and down.
const PadRegistration=(()=>{
 const side=160,limit=16; // ±50 m search, independent of sensor and preview size.

 // Remove broad changes in illumination without relying on absolute RGB values.
 function features(gray){
  const stride=side+1,sum=new Float64Array(stride*stride);
  for(let y=0;y<side;y++){
   let row=0;
   for(let x=0;x<side;x++){
    row+=gray[y*side+x];
    sum[(y+1)*stride+x+1]=sum[y*stride+x+1]+row;
   }
  }
  function mean(x,y,r){
   const l=Math.max(0,x-r),t=Math.max(0,y-r),b=Math.min(side,y+r+1),right=Math.min(side,x+r+1);
   return (sum[b*stride+right]-sum[b*stride+l]-sum[t*stride+right]+sum[t*stride+l])/((right-l)*(b-t));
  }
  const out=new Float32Array(side*side);
  for(let y=0;y<side;y++)for(let x=0;x<side;x++)out[y*side+x]=mean(x,y,1)-mean(x,y,9);
  return out;
 }

 function sample(img){
  const canvas=document.createElement("canvas");
  canvas.width=canvas.height=side;
  const ctx=canvas.getContext("2d",{willReadFrequently:true});
  ctx.imageSmoothingQuality="high";
  ctx.drawImage(img,0,0,side,side);
  const pixels=ctx.getImageData(0,0,side,side).data,gray=new Float32Array(side*side);
  for(let i=0;i<gray.length;i++)gray[i]=(pixels[4*i]+pixels[4*i+1]+pixels[4*i+2])/3;
  return features(gray);
 }

 // Zero-mean normalized cross-correlation on a fixed template. The outer
 // margin keeps every candidate fully inside the moving image, without wrap.
 function match(ref,moving,top,bottom,cx,cy,radius){
  const count=(side-2*limit)*(bottom-top);
  let sum=0,squares=0;
  for(let y=top;y<bottom;y++)for(let x=limit;x<side-limit;x++){
   const a=ref[y*side+x];sum+=a;squares+=a*a;
  }
  const variance=squares-sum*sum/count;
  if(variance<count)return null;
  const size=radius*2+1,scores=new Float32Array(size*size);
  let best=-Infinity,px=0,py=0;
  for(let j=0;j<size;j++)for(let i=0;i<size;i++){
   const dx=cx+i-radius,dy=cy+j-radius;
   if(Math.max(Math.abs(dx),Math.abs(dy))>limit)continue;
   const offset=dy*side+dx;
   let total=0,power=0,dot=0;
   for(let y=top;y<bottom;y++){
    const end=(y+1)*side-limit;
    for(let k=y*side+limit;k<end;k++){
     const b=moving[k-offset];total+=b;power+=b*b;dot+=ref[k]*b;
    }
   }
   const v=power-total*total/count;
   const score=v<count?0:(dot-sum*total/count)/Math.sqrt(variance*v);
   scores[j*size+i]=score;
   if(score>best){best=score;px=i;py=j;}
  }
  if(!px||!py||px===size-1||py===size-1||best<.4)return null;
  const dx=cx+px-radius,dy=cy+py-radius;
  if(Math.max(Math.abs(dx),Math.abs(dy))>=limit)return null;
  // Require a distinct peak and refine it to subpixel precision.
  for(let j=0;j<size;j++)for(let i=0;i<size;i++){
   if(Math.max(Math.abs(i-px),Math.abs(j-py))>5&&scores[j*size+i]>best-.1)return null;
  }
  const k=py*size+px;
  function sub(step){
   const l=scores[k-step],h=scores[k+step],den=l-2*best+h;
   return den < -1e-8 ? .5*(l-h)/den : 0;
  }
  return {dx:dx+sub(1),dy:dy+sub(size),score:best};
 }

 // The original clearing north of the access road is present throughout
 // construction. Never chain offsets through consecutive dates.
 function landmark(anchor,moving){
  return match(anchor,moving,limit,40,0,0,limit);
 }

 // Refine on the woods before clearing and on the wider scene once the
 // pad exists. A second fixed template must itself match the same landmark.
 // Ignore refinements that disagree with the landmark by more than 8 m.
 function align(anchor,moving,post=null){
  const ground=landmark(anchor,moving);
  if(!ground)return null;
  const base=post?.offset||{dx:0,dy:0};
  const fine=match(post?.image||anchor,moving,post?limit:48,side-limit,
                   Math.round(ground.dx-base.dx),Math.round(ground.dy-base.dy),4);
  if(fine){
   const dx=fine.dx+base.dx,dy=fine.dy+base.dy;
   if(Math.hypot(dx-ground.dx,dy-ground.dy)<=8*side/500 && Math.max(Math.abs(dx),Math.abs(dy))<limit)
    return {dx:dx/side,dy:dy/side};
  }
  return {dx:ground.dx/side,dy:ground.dy/side};
 }

 return {side,features,sample,landmark,align};
})();
if(typeof module!=="undefined")module.exports=PadRegistration;
