<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Tests;

use Tak\Asyncio\TaskState;

use Tak\Asyncio\DeferredCancellation;

use Tak\Asyncio\Sync\RateLimiter;

use Tak\Asyncio\Process\Process;

use Tak\Asyncio\Http\Uri;

use Tak\Asyncio\Http\Auth;

use Tak\Asyncio\Http\Body;

use Tak\Asyncio\Http\Hpack;

use Tak\Asyncio\Http\Client;

use Tak\Asyncio\Http\Cookie;

use Tak\Asyncio\Http\Router;

use Tak\Asyncio\Http\Upload;

use Tak\Asyncio\Http\Headers;

use Tak\Asyncio\Http\Request;

use Tak\Asyncio\Http\Response;

use Tak\Asyncio\Http\CookieJar;

use Tak\Asyncio\Http\HttpError;

use Tak\Asyncio\Http\Multipart;

use Tak\Asyncio\Http\WebSocket;

use Tak\Asyncio\Http\Middleware;

use Tak\Asyncio\Http\StaticFiles;

use Tak\Asyncio\Http\Server as HttpServer;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

use function Tak\Asyncio\all;

use function Tak\Asyncio\async;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\spawn;

use function Tak\Asyncio\Socket\connect;

function httpServer(callable $handler,mixed ...$options) : HttpServer {
	$server = (new HttpServer($handler,...$options))->listen('127.0.0.1',0);
	Suite::$servers []= $server;
	return $server;
}

function httpsServer(callable $handler,mixed ...$options) : HttpServer {
	$files = certificates();
	$server = (new HttpServer($handler,...$options))->listen('127.0.0.1',0,new TlsContext(certificateFile : $files['cert'],privateKeyFile : $files['key']));
	Suite::$servers []= $server;
	return $server;
}

function httpClient(mixed ...$options) : Client {
	return new Client(...($options + array('resolver'=>local(),'timeout'=>10)));
}

function secureClient(mixed ...$options) : Client {
	return httpClient(...($options + array('tls'=>new TlsContext(caFile : certificates()['ca']))));
}

function raw(int $port,string $payload,float $timeout = 2,bool $shutdown = false) : string {
	$socket = connect('127.0.0.1',$port,2);
	$socket->write($payload);
	$shutdown and $socket->shutdown();
	$data = strval(null);
	try {
		while(true){
			$chunk = $socket->read(null,$timeout);
			if($chunk === false or $chunk === strval(null)){
				break;
			}
			$data .= $chunk;
		}
	} catch(\Throwable){
	}
	$socket->close();
	return $data;
}

test('http : parses URIs , query strings , headers and cookies',function() : void {
	$uri = Uri::parse('HTTPS://User:P%40ss@Example.COM:8443/a%20b/c d?x=1&y[]=2&y[]=3#frag');
	same('https',$uri->scheme);
	same('example.com',$uri->host);
	same(8443,$uri->port);
	same('User',$uri->user);
	same('P@ss',$uri->password);
	same('/a%20b/c%20d',$uri->path);
	same(array('x'=>'1','y'=>array('2','3')),$uri->getQuery());
	same('https://User:P%40ss@example.com:8443/a%20b/c%20d?x=1&y%5B%5D=2&y%5B%5D=3#frag',strval($uri));
	same('/a%20b/c%20d?x=1&y%5B%5D=2&y%5B%5D=3',$uri->getTarget());
	same(null,Uri::parse('https://example.com:443/')->port);
	same(443,Uri::parse('https://example.com')->getPort());
	same('/',Uri::parse('http://example.com')->path);
	same('[::1]',Uri::parse('http://[::1]:8080/x')->host);
	same('http://[::1]:8080',Uri::parse('http://[::1]:8080/x')->getOrigin());
	$base = Uri::parse('http://a/b/c/d;p?q');
	foreach(array('g'=>'http://a/b/c/g','./g'=>'http://a/b/c/g','g/'=>'http://a/b/c/g/','/g'=>'http://a/g','//g'=>'http://g/','?y'=>'http://a/b/c/d;p?y','g?y'=>'http://a/b/c/g?y','#s'=>'http://a/b/c/d;p?q#s','..'=>'http://a/b/','../g'=>'http://a/b/g','../..'=>'http://a/','../../g'=>'http://a/g','../../../g'=>'http://a/g','/./g'=>'http://a/g','g/./h'=>'http://a/b/c/g/h','g/../h'=>'http://a/b/c/h','https://x/y'=>'https://x/y',''=>'http://a/b/c/d;p?q') as $reference => $expected){
		same($expected,strval($base->resolve(strval($reference))),'Resolving '.$reference);
	}
	same('http://a/b?x=1&z%5Bk%5D=v&n=2',strval(Uri::parse('http://a/b?x=1')->withQuery(array('z'=>array('k'=>'v'),'n'=>2,'skip'=>null))));
	same('a=1&b%5B%5D=x&b%5B%5D=y&c=1&d=0',Uri::buildQuery(array('a'=>1,'b'=>array('x','y'),'c'=>true,'d'=>false)));
	same(array('a'=>array('b'=>array('c'=>'1')),'plus'=>'x y'),Uri::parseQuery('a[b][c]=1&plus=x+y'));
	throws(\InvalidArgumentException::class,fn() : Uri => Uri::parse("http://a/b\r\nx"));
	throws(\InvalidArgumentException::class,fn() : Uri => Uri::parse('http://a:99999/'));
	$headers = new Headers(array('Content-Type'=>'text/html; charset="utf-8"','Set-Cookie'=>array('a=1','b=2'),array('X-Multi','1')));
	$headers->add('x-multi','2');
	same('text/html; charset="utf-8"',$headers->get('CONTENT-TYPE'));
	same('1, 2',$headers->get('X-Multi'));
	same(array('a=1','b=2'),$headers->all('set-cookie'));
	same(array(0=>'text/html','charset'=>'utf-8'),Headers::parameters($headers->get('content-type')));
	truthy($headers->contains('x-multi','2') and $headers->has('X-MULTI') and $headers->has('nope') === false);
	same(5,count($headers));
	same("Content-Type: text/html; charset=\"utf-8\"\r\nSet-Cookie: a=1\r\nSet-Cookie: b=2\r\nX-Multi: 1\r\nX-Multi: 2\r\n",strval($headers));
	throws(\InvalidArgumentException::class,fn() : Headers => $headers->set('x-bad',"a\r\nInjected: 1"));
	throws(\InvalidArgumentException::class,fn() : Headers => $headers->set('bad name','1'));
	same(null,$headers->remove('x-multi')->get('x-multi'));
	$origin = Uri::parse('https://shop.example.com/account/orders/1');
	$cookie = Cookie::parse('sid=abc; Path=/account; Domain=.example.com; Secure; HttpOnly; SameSite=Strict; Max-Age=60',$origin);
	same(array('sid','abc','example.com','/account',true,true,'Strict',false),array($cookie->name,$cookie->value,$cookie->domain,$cookie->path,$cookie->secure,$cookie->httpOnly,$cookie->sameSite,$cookie->hostOnly));
	truthy($cookie->matches(Uri::parse('https://www.example.com/account/x')) and $cookie->matches(Uri::parse('https://example.com/account')));
	truthy($cookie->matches(Uri::parse('http://www.example.com/account')) === false,'Secure cookies are not sent over http');
	truthy($cookie->matches(Uri::parse('https://www.example.com/accounting')) === false and $cookie->matches(Uri::parse('https://badexample.com/account')) === false);
	same('/account/orders',Cookie::parse('a=b',$origin)->path);
	truthy(Cookie::parse('a=b',$origin)->hostOnly and Cookie::parse('a=b',$origin)->matches(Uri::parse('https://sub.shop.example.com/account/orders/2')) === false);
	same(null,Cookie::parse('a=b; Domain=other.com',$origin));
	same(null,Cookie::parse('a=b; Domain=com',$origin));
	same(null,Cookie::parse('__Host-a=b; Path=/; Secure; Domain=example.com',$origin));
	same(null,Cookie::parse('__Secure-a=b; Path=/',$origin));
	same(null,Cookie::parse('a=b; Secure',Uri::parse('http://example.com/')));
	same(null,Cookie::parse('a=b; SameSite=None',$origin));
	same(null,Cookie::parse('novalue',$origin));
	truthy(Cookie::parse('__Host-a=b; Path=/; Secure',$origin) instanceof Cookie);
	truthy(Cookie::parse('old=1; Expires=Wed, 21 Oct 2015 07:28:00 GMT',$origin)->isExpired());
	same(array('a'=>'1','b'=>'two words','c'=>''),Cookie::parseHeader('a=1; b="two words"; c=; a=ignored'));
	$jar = new CookieJar(maxPerDomain : 3,maxTotal : 5);
	same(2,$jar->capture($origin,array('set-cookie'=>array('sid=abc; Path=/; Secure','theme=dark; Path=/account; Max-Age=100','gone=1; Max-Age=0','bad=1; Domain=evil.test'))));
	same('theme=dark; sid=abc',$jar->header('https://shop.example.com/account/x'));
	same('sid=abc',$jar->header('https://shop.example.com/'));
	same(null,$jar->header('http://shop.example.com/'));
	same(null,$jar->header('https://other.example.com/'));
	$jar->capture($origin,array('set-cookie'=>array('sid=; Max-Age=0; Path=/')));
	same(null,$jar->get('sid'));
	$jar->capture($origin,array('set-cookie'=>array('strict=1; Path=/; SameSite=Strict','lax=1; Path=/; SameSite=Lax')));
	same('lax=1',$jar->header('https://shop.example.com/',crossSite : true));
	same(null,$jar->header('https://shop.example.com/',crossSite : true,safe : false));
	for($i = 0;$i < 6;$i++){
		$jar->capture('http://h'.$i.'.test/',array('set-cookie'=>'k=v; Max-Age=50'));
	}
	same(5,count($jar));
	$file = tempnam(sys_get_temp_dir(),'jar');
	$jar->save($file);
	$restored = CookieJar::open($file);
	same('k=v',$restored->header('http://h5.test/'));
	same(null,$restored->header('https://shop.example.com/'),'Session cookies are not persisted');
	unlink($file);
	same('a=b; Expires=Thu, 01 Jan 1970 00:01:40 GMT; Max-Age=5; Domain=x.test; Path=/p; Secure; HttpOnly; SameSite=Lax',strval(new Cookie('a','b',100,'x.test','/p',true,true,'Lax',maxAge : 5)));
	throws(\InvalidArgumentException::class,fn() : Cookie => new Cookie('bad name','x'));
});

test('http : encodes and decodes HPACK header blocks and Huffman strings',function() : void {
	$decoder = new Hpack;
	same(array(array(':method','GET'),array(':scheme','http'),array(':path','/'),array(':authority','www.example.com')),$decoder->decode(hex2bin('828684418cf1e3c2e5f23a6ba0ab90f4ff')));
	same(array(array(':method','GET'),array(':scheme','http'),array(':path','/'),array(':authority','www.example.com'),array('cache-control','no-cache')),$decoder->decode(hex2bin('828684be5886a8eb10649cbf')));
	same(array(array(':method','GET'),array(':scheme','https'),array(':path','/index.html'),array(':authority','www.example.com'),array('custom-key','custom-value')),$decoder->decode(hex2bin('828785bf408825a849e95ba97d7f8925a849e95bb8e8b4bf')));
	same(164,$decoder->getSize());
	same('828684418cf1e3c2e5f23a6ba0ab90f4ff',bin2hex((new Hpack)->encode(array(array(':method','GET'),array(':scheme','http'),array(':path','/'),array(':authority','www.example.com')))));
	$responses = new Hpack(256);
	same(array(array(':status','302'),array('cache-control','private'),array('date','Mon, 21 Oct 2013 20:13:21 GMT'),array('location','https://www.example.com')),$responses->decode(hex2bin('488264025885aec3771a4b6196d07abe941054d444a8200595040b8166e082a62d1bff6e919d29ad171863c78f0b97c8e9ae82ae43d3')));
	same(222,$responses->getSize());
	$responses->decode(hex2bin('4883640effc1c0bf'));
	same(array(':status','200'),$responses->decode(hex2bin('88c16196d07abe941054d444a8200595040b8166e084a62d1bffc05a839bd9ab77ad94e7821dd7f2e6c7b335dfdfcd5b3960d5af27087f3672c1ab270fb5291f9587316065c003ed4ee5b1063d5007'))[0]);
	same(215,$responses->getSize());
	$encoder = new Hpack;
	$peer = new Hpack;
	for($round = 0;$round < 200;$round++){
		$headers = array(array(':method','POST'),array(':path','/item/'.($round % 7)),array('x-id-'.($round % 5),bin2hex(random_bytes(1 + $round % 30))),array('user-agent','Asyncio test agent'),array('authorization','Bearer secret'),array('cookie','a=b'),array('x-binary',random_bytes(40)),array('x-large',str_repeat('y',6000)),array('x-empty',strval(null)));
		same($headers,$peer->decode($encoder->encode($headers),1 << 20));
	}
	same($encoder->getSize(),$peer->getSize());
	truthy($encoder->getSize() <= 4096);
	$encoder->resize(128);
	same(array(array('a','b')),$peer->decode($encoder->encode(array(array('a','b')))));
	truthy($peer->getSize() <= 128);
	throws(HttpError::class,fn() : array => (new Hpack)->decode(hex2bin('ff00')),'index');
	throws(HttpError::class,fn() : array => (new Hpack)->decode(hex2bin('3fe21f')),'table size');
	throws(HttpError::class,fn() : array => (new Hpack)->decode(hex2bin('0085f2b24a84')),'Truncated');
	throws(HttpError::class,fn() : array => (new Hpack)->decode(hex2bin('0081000141')),'padding');
	throws(HttpError::class,fn() : array => (new Hpack)->decode(hex2bin('00847fffffff0141')),'Huffman');
	throws(HttpError::class,fn() : array => (new Hpack)->decode(hex2bin('7fffffffffff7f')),'overflow');
	$error = throws(HttpError::class,fn() : array => $peer->decode($encoder->encode(array(array('x-huge',str_repeat('z',2000)))),1000),'larger than the limit');
	same(431,$error->getStatus());
});

function demo() : Router {
	$router = new Router;
	$router->get('/',fn() : string => 'home');
	$router->get('/users/{id:\d+}',fn(Request $request) : array => array('id'=>intval($request->getParam('id')),'query'=>$request->getQuery(),'version'=>$request->getVersion(),'client'=>$request->getClient()['address']));
	$router->get('/files/{path*}',fn(Request $request) : string => $request->getParam('path'));
	$router->add(array('POST','PUT','PATCH','DELETE'),'/echo',function(Request $request) : Response {
		$body = $request->text();
		return Response::text($body,200,array('x-method'=>$request->getMethod(),'x-type'=>strval($request->getHeader('content-type')),'x-length'=>strval($request->getHeader('content-length','none')),'x-trailer'=>strval($request->getBody()->getTrailers()['x-sum'] ?? 'none')));
	});
	$router->post('/json',fn(Request $request) : array => array('received'=>$request->json()));
	$router->post('/form',fn(Request $request) : array => array('fields'=>$request->form(),'files'=>array_map(static fn(Upload $file) : array => array($file->filename,$file->type,$file->size,md5($file->getContents())),$request->files())));
	$router->get('/bytes/{count:\d+}',fn(Request $request) : Response => Response::stream((function() use($request) : \Generator {
		for($left = intval($request->getParam('count')),$index = 0;$left > 0;$left -= 8192,$index++){
			yield str_repeat(chr(65 + $index % 26),min(8192,$left));
		}
	})()));
	$router->get('/sized/{count:\d+}',fn(Request $request) : Response => Response::text(str_repeat('s',intval($request->getParam('count')))));
	$router->get('/trailers',function() : Response {
		$body = Body::from((function() : \Generator {
			yield 'part one , ';
			yield 'part two';
		})());
		return Response::stream($body->setTrailers(array('x-checksum'=>md5('part one , part two'))),200,array('trailer'=>'x-checksum'));
	});
	$router->get('/slow/{ms:\d+}',function(Request $request) : string {
		delay(intval($request->getParam('ms')) / 1000);
		return 'slept '.$request->getParam('ms');
	});
	$router->get('/status/{code:\d+}',fn(Request $request) : Response => Response::text('status '.$request->getParam('code'),intval($request->getParam('code'))));
	$router->get('/headers',fn(Request $request) : array => $request->getHeaders()->toArray());
	$router->get('/empty',fn() : null => null);
	$router->get('/fail',fn() : never => throw new \LogicException('The handler exploded'));
	$router->get('/teapot',fn() : never => throw new HttpError('No coffee here',418));
	return $router;
}

test('http : serves and requests over HTTP/1.1 with keep-alive , chunked bodies and trailers',function() : void {
	$log = array();
	$server = httpServer(demo(),http2 : false,log : function(array $entry) use(& $log) : void {
		$log []= $entry['method'].chr(32).$entry['target'].chr(32).$entry['status'];
	});
	$base = 'http://127.0.0.1:'.$server->getPort();
	$client = httpClient(base : $base);
	$response = $client->get('/');
	same(array(200,'OK','1.1','home','text/html'),array($response->getStatus(),$response->getReason(),$response->getVersion(),$response->read(),$response->getContentType()));
	same('Asyncio',$response->getHeader('server'));
	truthy(strtotime(strval($response->getHeader('date'))) > time() - 60);
	same(array('id'=>42,'query'=>array('a'=>'1','tags'=>array('x','y z')),'version'=>'1.1','client'=>'127.0.0.1'),$client->get('/users/42',query : array('a'=>1,'tags'=>array('x','y z')))->decode());
	same('a/b c/d.txt',$client->get('/files/a/b%20c/d.txt')->read());
	same(404,$client->get('/users/abc')->getStatus());
	$response = $client->request('PURGE','/echo');
	same(array(405,'POST, PUT, PATCH, DELETE, OPTIONS'),array($response->getStatus(),$response->getHeader('allow')));
	same(array(204,'POST, PUT, PATCH, DELETE, OPTIONS'),array($client->options('/echo')->getStatus(),$client->options('/echo')->getHeader('allow')));
	same(array(204,''),array($client->get('/empty')->getStatus(),$client->get('/empty')->read()));
	$response = $client->head('/sized/5000');
	same(array(200,'5000',''),array($response->getStatus(),$response->getHeader('content-length'),$response->read()));
	$response = $client->post('/echo',body : 'plain body',headers : array('content-type'=>'text/x-test'));
	same(array('plain body','POST','text/x-test','10'),array($response->read(),$response->getHeader('x-method'),$response->getHeader('x-type'),$response->getHeader('x-length')));
	same(array('received'=>array('name'=>'تک','n'=>array(1,2.5,null,true))),$client->post('/json',json : array('name'=>'تک','n'=>array(1,2.5,null,true)))->decode());
	same(array('received'=>array('auto'=>'serialized')),$client->post('/json',body : array('auto'=>'serialized'))->decode());
	same(array('fields'=>array('a'=>'1','b'=>array('x','y')),'files'=>array()),$client->post('/form',form : array('a'=>1,'b'=>array('x','y')))->decode());
	$upload = (function() : \Generator {
		for($i = 0;$i < 40;$i++){
			yield str_repeat(chr(97 + $i % 26),5000);
			$i % 10 === 0 and delay(0.001);
		}
	})();
	$body = Body::from($upload)->setTrailers(array('x-sum'=>'trailing'));
	$response = $client->put('/echo',body : $body);
	same(array(200000,'PUT','none','trailing'),array(strlen($response->read()),$response->getHeader('x-method'),$response->getHeader('x-length'),$response->getHeader('x-trailer')));
	$response = $client->get('/bytes/3000000');
	same(null,$response->getHeader('content-length'));
	same('chunked',$response->getHeader('transfer-encoding'));
	$received = 0;
	$chunks = 0;
	foreach($response->getBody() as $chunk){
		$received += strlen($chunk);
		$chunks++;
	}
	truthy($received === 3000000 and $chunks > 10,'The body was streamed in '.$chunks.' chunks');
	$response = $client->get('/trailers');
	same('part one , part two',$response->read());
	same(array('x-checksum'=>md5('part one , part two')),$response->getTrailers());
	same(array(418,'No coffee here'),array($client->get('/teapot')->getStatus(),$client->get('/teapot')->read()));
	same(array(500,'Internal Server Error'),array($client->get('/fail')->getStatus(),$client->get('/fail')->read()));
	$error = throws(HttpError::class,fn() : Response => $client->get('/status/503')->throw(),'503');
	truthy($error->retryable and $error->response->getStatus() === 503);
	$steady = httpClient(base : $base);
	$before = $server->getStats()['connections'];
	for($i = 0;$i < 20;$i++){
		same(strval($i),$steady->post('/echo',body : strval($i))->read());
		same(200,$steady->head('/')->getStatus());
		same(204,$steady->get('/empty')->getStatus());
	}
	same(array(1,59),array($steady->getStats()['pool']['created'],$steady->getStats()['pool']['reused']),'Every request reused one keep-alive connection');
	same($before + 1,$server->getStats()['connections']);
	$response = $steady->get('/');
	same(array('home',true,'http/1.1'),array($response->read(),$response->getInfo('reused'),$response->getInfo('protocol')));
	$steady->get('/sized/100');
	same('home',$steady->get('/')->read());
	same(2,$steady->getStats()['pool']['created'],'A response that was not read is not reused');
	$results = all(array_map(static fn(int $index) : \Closure => static fn() : string => $client->get('/slow/40',query : array('i'=>$index))->read(),range(1,6)));
	same(array_fill(0,6,'slept 40'),array_values($results));
	truthy($client->getStats()['pool']['created'] >= 6 and $client->getStats()['pool']['total'] <= 8);
	$old = httpClient();
	same('home',$old->request(new Request('GET',$base.'/',array('connection'=>'close')))->read());
	same('HTTP/1.1 200 OK',strtok(raw($server->getPort(),"GET / HTTP/1.0\r\n\r\n"),"\r"));
	$reply = raw($server->getPort(),"GET /bytes/20000 HTTP/1.0\r\nConnection: keep-alive\r\n\r\n");
	truthy(str_contains($reply,'connection: close') and str_contains($reply,'transfer-encoding') === false and strlen(substr($reply,strpos($reply,"\r\n\r\n") + 4)) === 20000);
	$reply = raw($server->getPort(),"GET / HTTP/1.1\r\nHost: a\r\n\r\nGET /empty HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n");
	same(2,substr_count($reply,'HTTP/1.1 '),'Pipelined requests are answered in order');
	truthy(strpos($reply,'HTTP/1.1 200 OK') < strpos($reply,'HTTP/1.1 204 No Content'));
	$reply = raw($server->getPort(),"POST /echo HTTP/1.1\r\nHost: a\r\nExpect: 100-continue\r\nContent-Length: 4\r\nConnection: close\r\n\r\nping");
	truthy(str_starts_with($reply,"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK") and str_ends_with($reply,'ping'));
	same('expected',$client->post('/echo',body : 'expected',headers : array('expect'=>'100-continue'))->read());
	truthy(in_array('GET /users/42?a=1&tags%5B%5D=x&tags%5B%5D=y%20z 200',$log,true) and in_array('GET /fail 500',$log,true),implode(' | ',array_slice($log,0,4)));
	$client->close();
	throws(\Throwable::class,fn() : Response => $client->get('/'),'closed');
	$server->close(0);
	throws(\Throwable::class,fn() : Response => httpClient(retries : 0)->get($base.'/'));
});

test('http : follows redirects , keeps cookies and authenticates with basic , bearer and digest',function() : void {
	$seen = array();
	$nonces = array();
	$router = new Router;
	$router->any('/redirect/{status:\d+}',function(Request $request) use(& $seen) : Response {
		$seen []= $request->getMethod().' redirect';
		return Response::redirect($request->getQuery('to','/landing'),intval($request->getParam('status')));
	});
	$router->any('/landing',function(Request $request) use(& $seen) : array {
		$seen []= $request->getMethod().' landing';
		return array('method'=>$request->getMethod(),'body'=>$request->text(),'type'=>$request->getHeader('content-type'),'authorization'=>$request->getHeader('authorization'),'cookie'=>$request->getHeader('cookie'),'custom'=>$request->getHeader('x-custom'));
	});
	$router->get('/loop',fn() : Response => Response::redirect('/loop'));
	$router->get('/chain/{left:\d+}',fn(Request $request) : Response => intval($request->getParam('left')) > 0 ? Response::redirect('../chain/'.(intval($request->getParam('left')) - 1)) : Response::text('end of chain'));
	$router->get('/cookies/set',fn(Request $request) : Response => Response::redirect('/cookies/show')->setCookie('session','s3cret',httpOnly : true)->setCookie('pref','dark',maxAge : 300,path : '/cookies')->setCookie(new Cookie('scoped','x',path : '/elsewhere')));
	$router->get('/cookies/show',fn(Request $request) : array => $request->getCookies());
	$router->get('/cookies/clear',fn() : Response => Response::text('cleared')->clearCookie('session'));
	$router->get('/basic',fn(Request $request) : string => 'hello '.$request->getAttribute('user'),Middleware::basicAuth(array('tak'=>'pa:ss')));
	$router->get('/bearer',fn(Request $request) : string => 'token of '.$request->getAttribute('user'),Middleware::bearerAuth(fn(string $token) : ? string => $token === 'valid-2' ? 'tak' : null));
	$router->add(array('GET','POST'),'/digest/{algorithm}/{qop}',function(Request $request) use(& $nonces) : Response {
		$algorithm = $request->getParam('algorithm');
		$qop = $request->getParam('qop');
		$challenge = function(bool $stale = false) use($algorithm,$qop,& $nonces) : Response {
			$nonce = bin2hex(random_bytes(8));
			$nonces[$nonce] = 0;
			return Response::text('Unauthorized',401,array('www-authenticate'=>'Digest realm="asyncio@test", nonce="'.$nonce.'", opaque="0p4qu3", algorithm='.$algorithm.($qop === 'none' ? strval(null) : ', qop="'.$qop.'"').($stale ? ', stale=true' : strval(null))));
		};
		if(preg_match('/^Digest (.*)$/',strval($request->getHeader('authorization')),$match) !== 1){
			return $challenge();
		}
		$fields = Headers::parameters($match[1]);
		if(isset($nonces[$fields['nonce']]) === false){
			return $challenge(true);
		}
		$hash = fn(string $data) : string => hash(array('MD5'=>'md5','SHA-256'=>'sha256','SHA-512-256'=>'sha512/256')[str_replace('-sess',strval(null),$algorithm)],$data);
		$first = $hash('tak:asyncio@test:digest pass');
		if(str_ends_with($algorithm,'-sess')){
			$first = $hash($first.chr(58).$fields['nonce'].chr(58).$fields['cnonce']);
		}
		$second = $hash($request->getMethod().chr(58).$fields['uri'].(($fields['qop'] ?? null) === 'auth-int' ? chr(58).$hash($request->text()) : strval(null)));
		$expected = isset($fields['qop']) ? $hash(implode(chr(58),array($first,$fields['nonce'],$fields['nc'],$fields['cnonce'],$fields['qop'],$second))) : $hash($first.chr(58).$fields['nonce'].chr(58).$second);
		if(hash_equals($expected,$fields['response']) === false or $fields['username'] !== 'tak' or $fields['opaque'] !== '0p4qu3' or $fields['uri'] !== $request->getUri()->getTarget()){
			return $challenge();
		}
		if(isset($fields['nc'])){
			if(hexdec($fields['nc']) !== ++$nonces[$fields['nonce']]){
				return $challenge();
			}
			if($request->getQuery('expire') === '1' and $nonces[$fields['nonce']] === 2){
				unset($nonces[$fields['nonce']]);
				return $challenge(true);
			}
		}
		return Response::text('digest ok '.($fields['qop'] ?? 'legacy').chr(32).($fields['nc'] ?? '-'));
	});
	$server = httpServer($router,http2 : false);
	$other = httpServer($router,http2 : false);
	$base = 'http://127.0.0.1:'.$server->getPort();
	$foreign = 'http://localhost:'.$other->getPort();
	$client = httpClient(base : $base);
	foreach(array(301=>'GET',302=>'GET',303=>'GET',307=>'POST',308=>'POST') as $status => $method){
		$seen = array();
		$response = $client->post('/redirect/'.$status,body : 'payload',headers : array('content-type'=>'text/plain','x-custom'=>'kept'));
		$data = $response->decode();
		same(array($method,$method === 'POST' ? 'payload' : '',$method === 'POST' ? 'text/plain' : null,'kept'),array($data['method'],$data['body'],$data['type'],$data['custom']),'Redirect '.$status);
		same(array('POST redirect',$method.' landing'),$seen);
		same(array($status,1,$base.'/landing'),array($response->getPrevious()->getStatus(),$response->getInfo('redirects'),$response->getInfo('uri')));
	}
	same('HEAD',$client->head('/redirect/303')->getRequest()->getMethod());
	same('DELETE',$client->delete('/redirect/302')->decode()['method']);
	same('GET',$client->delete('/redirect/303')->decode()['method']);
	same('end of chain',$client->get('/chain/5')->read());
	same(5,$client->get('/chain/5')->getInfo('redirects'));
	throws(HttpError::class,fn() : Response => $client->get('/loop'),'redirected more than 10 times');
	throws(HttpError::class,fn() : Response => $client->get('/chain/5',redirects : 3),'more than 3 times');
	same(array(302,'/landing'),array($client->get('/redirect/302',redirects : 0)->getStatus(),$client->get('/redirect/302',redirects : 0)->getHeader('location')));
	$stream = (function() : \Generator {
		yield 'one shot';
	})();
	same(307,$client->post('/redirect/307',body : $stream)->getStatus(),'A body that can not be replayed is not resent');
	$events = array();
	$client->on('redirect',function(Request $from,Response $response,Request $to) use(& $events) : void {
		$events []= $response->getStatus().' to '.$to->getUri()->getTarget();
	});
	$data = $client->get('/redirect/302',query : array('to'=>$foreign.'/landing'),headers : array('authorization'=>'Bearer private','cookie'=>'manual=1','x-custom'=>'kept'))->decode();
	same(array(null,null,'kept'),array($data['authorization'],$data['cookie'],$data['custom']),'Credentials are not forwarded to another origin');
	same(array('302 to /landing'),$events);
	$data = $client->get('/redirect/302',headers : array('authorization'=>'Bearer private','cookie'=>'manual=1'))->decode();
	same(array('Bearer private','manual=1'),array($data['authorization'],$data['cookie']));
	same(302,$client->get('/redirect/302',query : array('to'=>'ftp://example.test/file'))->getStatus());
	same(array('pref'=>'dark','session'=>'s3cret'),$client->get('/cookies/set')->decode());
	$jar = $client->getCookieJar();
	same(array(true,null,'/cookies',false),array($jar->get('session')->httpOnly,$jar->get('session')->expires,$jar->get('pref')->path,$jar->get('pref')->isSession()));
	same('session=s3cret',$client->get('/landing')->decode()['cookie']);
	same('manual=1; session=s3cret',$client->get('/landing',headers : array('cookie'=>'manual=1'))->decode()['cookie']);
	same(null,$client->get($foreign.'/landing')->decode()['cookie'],'Cookies are scoped to their host');
	$client->get('/cookies/clear');
	same(array('pref'=>'dark'),$client->get('/cookies/show')->decode());
	same(array(),httpClient(base : $base,cookies : false)->get('/cookies/set')->decode());
	same(array('a'=>'1'),httpClient(base : $base,cookies : false)->get('/cookies/show',headers : array('cookie'=>'a=1'))->decode());
	same(array(401,'Basic realm="Restricted", charset="UTF-8"'),array($client->get('/basic')->getStatus(),$client->get('/basic')->getHeader('www-authenticate')));
	same('hello tak',$client->get('/basic',auth : Auth::basic('tak','pa:ss'))->read());
	same(401,$client->get('/basic',auth : Auth::basic('tak','wrong'))->getStatus());
	same(401,$client->get('/basic',auth : Auth::basic('nobody','pa:ss'))->getStatus());
	$authorized = httpClient(base : $base,auth : Auth::basic('tak','pa:ss'));
	same('hello tak',$authorized->get('/basic')->read());
	same(401,$authorized->get('/basic',auth : false)->getStatus());
	same(null,$authorized->get('/redirect/302',query : array('to'=>$foreign.'/landing'))->decode()['authorization']);
	same('token of tak',$client->get('/bearer',auth : Auth::bearer('valid-2'))->read());
	same(401,$client->get('/bearer',auth : Auth::bearer('expired'))->getStatus());
	$issued = 0;
	same('token of tak',$client->get('/bearer',auth : Auth::bearer(function() use(& $issued) : string {
		return 'valid-'.++$issued;
	}))->read(),'A rejected token is refreshed once');
	same(2,$issued);
	foreach(array(array('MD5','auth'),array('MD5','none'),array('SHA-256','auth'),array('SHA-512-256','auth'),array('MD5-sess','auth'),array('SHA-256','auth-int'),array('SHA-256','auth, auth-int')) as list($algorithm,$qop)){
		$digest = httpClient(base : $base,auth : Auth::digest('tak','digest pass'));
		$path = '/digest/'.$algorithm.chr(47).rawurlencode($qop);
		$expected = $qop === 'none' ? 'legacy' : ($qop === 'auth-int' ? 'auth-int' : 'auth');
		same('digest ok '.$expected.chr(32).($qop === 'none' ? chr(45) : '00000001'),$digest->get($path,query : array('q'=>'1'))->read(),$algorithm.chr(32).$qop);
		if($qop !== 'none'){
			same('digest ok '.$expected.' 00000002',$digest->post($path,body : 'signed body')->read(),'The nonce is reused with a growing counter');
		}
	}
	same(401,httpClient(base : $base,auth : Auth::digest('tak','wrong'))->get('/digest/SHA-256/auth')->getStatus());
	$digest = httpClient(base : $base,auth : Auth::digest('tak','digest pass'));
	same('digest ok auth 00000001',$digest->get('/digest/MD5/auth',query : array('expire'=>'1'))->read());
	same('digest ok auth 00000001',$digest->get('/digest/MD5/auth',query : array('expire'=>'1'))->read(),'A stale nonce is replaced without failing');
	$custom = Auth::custom(fn(Request $request) : Request => $request->setHeader('x-custom','signed '.$request->getUri()->path));
	same('signed /landing',$client->get('/landing',auth : $custom)->decode()['custom']);
});

test('http : uploads multipart forms , serves static files with ranges and saves downloads',function() : void {
	$directory = sys_get_temp_dir().DIRECTORY_SEPARATOR.'asyncio-static-'.getmypid();
	@mkdir($directory.'/sub',0700,true);
	$binary = random_bytes(300000);
	file_put_contents($directory.'/index.html','<h1>index</h1>');
	file_put_contents($directory.'/data.bin',$binary);
	file_put_contents($directory.'/sub/note.txt','a note');
	file_put_contents($directory.'/.secret','hidden');
	file_put_contents(dirname($directory).'/asyncio-outside-'.getmypid().'.txt','outside');
	@symlink(dirname($directory).'/asyncio-outside-'.getmypid().'.txt',$directory.'/escape.txt');
	try {
		$router = demo();
		$router->files('/static',$directory,maxAge : 60);
		$router->post('/limited',fn(Request $request) : array => array_keys($request->form(maxFileSize : 1000) + $request->files()));
		$router->post('/store',function(Request $request) use($directory) : array {
			$file = $request->files()['document'];
			$file->moveTo($directory.DIRECTORY_SEPARATOR.'stored-'.$file->getSafeName());
			return array('name'=>$file->getSafeName(),'moved'=>$file->isMoved(),'extension'=>$file->getExtension());
		});
		$server = httpServer($router,http2 : false,maxBodySize : 1 << 20);
		$base = 'http://127.0.0.1:'.$server->getPort();
		$client = httpClient(base : $base);
		$form = new Multipart(array('title'=>'Report "Q3"','tags'=>array('a','b'),'flag'=>true));
		$form->add('avatar',$binary,'photo.png');
		$form->addFile('note',$directory.'/sub/note.txt');
		$form->add('inline',array('not','a','list') === array() ? strval(null) : 'x',null,'text/x-custom');
		truthy(is_int($form->getLength()) and str_starts_with($form->getContentType(),'multipart/form-data; boundary=asyncio'));
		$data = $client->post('/form',multipart : $form)->decode();
		same(array('title'=>'Report "Q3"','tags'=>'b','flag'=>'1','inline'=>'x'),$data['fields']);
		same(array('avatar'=>array('photo.png','image/png',300000,md5($binary)),'note'=>array('note.txt','text/plain',6,md5('a note'))),$data['files']);
		$data = $client->post('/form',multipart : array('tags[]'=>array('a','b'),'k[x]'=>'nested','doc'=>Upload::from($directory.'/index.html'),'raw'=>array('contents'=>'raw bytes','filename'=>'r.dat','type'=>'application/x-raw')))->decode();
		same(array('tags'=>array('a','b'),'k'=>array('x'=>'nested')),$data['fields']);
		same(array('doc'=>array('index.html','text/html',14,md5('<h1>index</h1>')),'raw'=>array('r.dat','application/x-raw',9,md5('raw bytes'))),$data['files']);
		$streamed = new Multipart;
		$streamed->add('big',(function() use($binary) : \Generator {
			foreach(str_split($binary,7919) as $piece){
				yield $piece;
			}
		})(),'stream.bin','application/octet-stream');
		same(null,$streamed->getLength());
		same(array('stream.bin','application/octet-stream',300000,md5($binary)),$client->post('/form',multipart : $streamed)->decode()['files']['big']);
		same(array('name'=>'evil_name.PHP','moved'=>true,'extension'=>'php'),$client->post('/store',multipart : array('document'=>array('contents'=>'<?php','filename'=>'../../evil name.PHP')))->decode());
		same('<?php',file_get_contents($directory.'/stored-evil_name.PHP'));
		same(array(),glob(sys_get_temp_dir().'/asyncio??????'),'Temporary uploads are removed');
		same(413,$client->post('/limited',multipart : array('f'=>array('contents'=>str_repeat('x',1001),'filename'=>'f.bin')))->getStatus());
		same(array('small','f'),$client->post('/limited',multipart : array('small'=>'v','f'=>array('contents'=>str_repeat('x',1000),'filename'=>'f.bin')))->decode());
		same(413,$client->post('/form',body : str_repeat('x',(1 << 20) + 1),headers : array('content-type'=>'application/x-www-form-urlencoded'))->getStatus());
		same(400,$client->post('/form',body : "--b\r\nContent-Disposition: form-data; name=\"a\"\r\n\r\nno closing boundary",headers : array('content-type'=>'multipart/form-data; boundary=b'))->getStatus());
		same(400,$client->post('/form',body : 'x',headers : array('content-type'=>'multipart/form-data'))->getStatus());
		same(400,$client->post('/json',body : '{broken',headers : array('content-type'=>'application/json'))->getStatus());
		$response = $client->get('/static/data.bin');
		$etag = $response->getHeader('etag');
		same(array(200,'application/octet-stream','300000','bytes','public, max-age=60',md5($binary)),array($response->getStatus(),$response->getHeader('content-type'),$response->getHeader('content-length'),$response->getHeader('accept-ranges'),$response->getHeader('cache-control'),md5($response->read())));
		truthy(str_starts_with($etag,'W/"') and strtotime($response->getHeader('last-modified')) === filemtime($directory.'/data.bin'));
		same(array(304,''),array($client->get('/static/data.bin',headers : array('if-none-match'=>$etag))->getStatus(),$client->get('/static/data.bin',headers : array('if-none-match'=>'"other", '.$etag))->read()));
		same(304,$client->get('/static/data.bin',headers : array('if-modified-since'=>$response->getHeader('last-modified')))->getStatus());
		same(200,$client->get('/static/data.bin',headers : array('if-modified-since'=>Headers::date(1000)))->getStatus());
		foreach(array('bytes=0-99'=>array(0,100),'bytes=299990-'=>array(299990,10),'bytes=-25'=>array(299975,25),'bytes=100-100'=>array(100,1),'bytes=250000-999999'=>array(250000,50000)) as $range => list($offset,$length)){
			$partial = $client->get('/static/data.bin',headers : array('range'=>$range));
			same(array(206,'bytes '.$offset.chr(45).($offset + $length - 1).'/300000',strval($length),md5(substr($binary,$offset,$length))),array($partial->getStatus(),$partial->getHeader('content-range'),$partial->getHeader('content-length'),md5($partial->read())),$range);
		}
		$invalid = $client->get('/static/data.bin',headers : array('range'=>'bytes=300000-'));
		same(array(416,'bytes */300000'),array($invalid->getStatus(),$invalid->getHeader('content-range')));
		same(200,$client->get('/static/data.bin',headers : array('range'=>'bytes=0-1,5-6'))->getStatus());
		same(206,$client->get('/static/data.bin',headers : array('range'=>'bytes=0-9','if-range'=>$etag))->getStatus());
		same(200,$client->get('/static/data.bin',headers : array('range'=>'bytes=0-9','if-range'=>'W/"stale"'))->getStatus());
		$head = $client->head('/static/data.bin');
		same(array(200,'300000',''),array($head->getStatus(),$head->getHeader('content-length'),$head->read()));
		same(array('<h1>index</h1>','text/html'),array($client->get('/static/')->read(),$client->get('/static')->getContentType()));
		same('a note',$client->get('/static/sub/note.txt')->read());
		foreach(array('/static/missing.txt','/static/.secret','/static/sub','/static/../'.basename($directory).'/index.html','/static/%2e%2e/%2e%2e/etc/passwd','/static/sub/..%2f..%2fetc/passwd','/static/escape.txt','/static/sub%00/note.txt','/static/..%5c..%5cetc/passwd') as $path){
			same(404,$client->get($path)->getStatus(),$path);
		}
		same('HTTP/1.1 404 Not Found',strtok(raw($server->getPort(),"GET /static/../../../../etc/passwd HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n"),"\r"));
		same(405,$client->post('/static/data.bin')->getStatus());
		$target = $directory.'/downloaded.bin';
		$progress = array();
		$response = $client->download('/static/data.bin',$target,progress : function(string $phase,int $bytes,? int $total) use(& $progress) : void {
			$progress []= array($phase,$bytes,$total);
		});
		same(array(300000,md5($binary)),array($response->getInfo('saved'),md5_file($target)));
		truthy(count($progress) >= 2 and end($progress) === array('download',300000,300000));
		throws(HttpError::class,fn() : Response => $client->download('/static/missing.txt',$target),'404');
		$progress = array();
		$client->post('/echo',body : Body::file($target),progress : function(string $phase,int $bytes,? int $total) use(& $progress) : void {
			$phase === 'upload' and $progress []= $bytes.chr(47).$total;
		})->read();
		same('300000/300000',end($progress));
		same(md5($binary),md5($client->put('/echo',body : fopen($target,'rb'))->read()));
		$inline = Response::file($directory.'/sub/note.txt',download : 'my "note".txt');
		same(array('text/plain; charset=utf-8','attachment; filename="my \"note\".txt"',6),array($inline->getHeader('content-type'),$inline->getHeader('content-disposition'),$inline->getBody()->getLength()));
		$files = new StaticFiles($directory,dotfiles : true);
		same('hidden',$files(new Request('GET','http://x/.secret'))->getBody()->buffer());
		same(404,$files(new Request('GET','http://x/nope'))->getStatus());
		same('fallback',$files(new Request('GET','http://x/nope'),fn() : string => 'fallback'));
		throws(\InvalidArgumentException::class,fn() : StaticFiles => new StaticFiles($directory.'/missing'));
	} finally {
		array_map(unlink(...),array_filter(array_merge(glob($directory.'/{,.}*',GLOB_BRACE),glob($directory.'/sub/*'),array(dirname($directory).'/asyncio-outside-'.getmypid().'.txt')),is_file(...)));
		@unlink($directory.'/escape.txt');
		@rmdir($directory.'/sub');
		@rmdir($directory);
	}
});

test('http : multiplexes HTTP/2 streams over one connection with flow control and trailers',function() : void {
	$peak = $running = 0;
	$cancelled = array();
	$router = demo();
	$router->get('/track/{ms:\d+}',function(Request $request) use(& $peak,& $running,& $cancelled) : string {
		$peak = max($peak,++$running);
		try {
			delay(intval($request->getParam('ms')) / 1000);
		} catch(\Throwable $error){
			$cancelled []= $request->getQuery('id');
			throw $error;
		} finally {
			$running--;
		}
		return 'tracked '.$request->getQuery('id');
	});
	$router->post('/digest',function(Request $request) : array {
		$hash = hash_init('md5');
		$size = 0;
		foreach($request->getBody() as $chunk){
			hash_update($hash,$chunk);
			$size += strlen($chunk);
		}
		return array('size'=>$size,'md5'=>hash_final($hash),'trailers'=>$request->getBody()->getTrailers());
	});
	$router->post('/ignore',fn() : Response => Response::text('not interested',403));
	$server = httpServer($router,maxStreams : 20);
	$base = 'http://127.0.0.1:'.$server->getPort();
	$client = httpClient(base : $base,http2 : 'prior',maxConnections : 1);
	$response = $client->get('/users/7',query : array('x'=>'y'),headers : array('cookie'=>'a=1; b=2'));
	same(array(200,'2','h2',array('id'=>7,'query'=>array('x'=>'y'),'version'=>'2','client'=>'127.0.0.1')),array($response->getStatus(),$response->getVersion(),$response->getInfo('protocol'),$response->decode()));
	same('a=1; b=2',$client->get('/headers',headers : array('cookie'=>'a=1; b=2'))->decode()['cookie'][0]);
	same(array('plain','POST','5'),array(($response = $client->post('/echo',body : 'plain'))->read(),$response->getHeader('x-method'),$response->getHeader('x-length')));
	same(array(204,''),array(($response = $client->get('/empty'))->getStatus(),$response->read()));
	same(array(200,'5000',''),array(($response = $client->head('/sized/5000'))->getStatus(),$response->getHeader('content-length'),$response->read()));
	same(array(418,'No coffee here'),array(($response = $client->get('/teapot'))->getStatus(),$response->read()));
	same(array(404,405),array($client->get('/nothing')->getStatus(),$client->request('PURGE','/echo')->getStatus()));
	$started = microtime(true);
	$results = all(array_map(static fn(int $id) : \Closure => static fn() : string => $client->get('/track/100',query : array('id'=>$id))->read(),range(1,60)));
	$elapsed = microtime(true) - $started;
	same('tracked 60',$results[59]);
	same(60,count(array_unique($results)));
	same(20,$peak,'The server limits concurrent streams');
	truthy($elapsed >= 0.29 and $elapsed < 2,'Sixty requests in windows of twenty took '.$elapsed.' seconds');
	same(array(1,1),array($server->getStats()['connections'],$client->getStats()['sessions']),'Every request shared one connection');
	$payload = random_bytes(3 << 20);
	$upload = Body::from((function() use($payload) : \Generator {
		foreach(str_split($payload,100000) as $index => $piece){
			yield $piece;
			$index % 8 === 0 and delay(0.001);
		}
	})())->setTrailers(array('x-sum'=>md5($payload)));
	same(array('size'=>3 << 20,'md5'=>md5($payload),'trailers'=>array('x-sum'=>md5($payload))),$client->post('/digest',body : $upload)->decode());
	same(md5($payload),md5($client->post('/echo',body : $payload)->read()),'Bodies larger than the flow control windows are echoed');
	$mixed = all(array(
		fn() : int => strlen($client->get('/bytes/4000000')->read()),
		fn() : string => $client->get('/sized/300000')->read()[299999],
		fn() : array => $client->post('/digest',body : $payload)->decode(),
		fn() : string => $client->get('/trailers')->read()
	));
	same(array(4000000,'s',3 << 20,'part one , part two'),array($mixed[0],$mixed[1],$mixed[2]['size'],$mixed[3]));
	$response = $client->get('/trailers');
	same(array('part one , part two',array('x-checksum'=>md5('part one , part two'))),array($response->read(),$response->getTrailers()));
	$response = $client->get('/bytes/5000000');
	$first = $response->getBody()->read();
	delay(0.05);
	truthy(strlen($first) > 0 and $client->get('/')->read() === 'home','A stalled stream does not block the connection');
	$response->getBody()->close();
	same('home',$client->get('/')->read());
	same(array(403,'not interested'),array(($response = $client->post('/ignore',body : (function() use($payload) : \Generator {
		foreach(str_split($payload,65536) as $piece){
			yield $piece;
			delay(0.002);
		}
	})()))->getStatus(),$response->read()),'A response can arrive before the upload ends');
	$task = spawn(fn() : string => $client->get('/track/5000',query : array('id'=>'gone'))->read());
	delay(0.05);
	$task->cancel();
	throws(CancelledError::class,fn() : mixed => $task->await());
	eventually(function() use(& $cancelled) : bool {
		return $cancelled === array('gone');
	},2,'The handler of a reset stream is cancelled');
	throws(TimeoutError::class,fn() : Response => $client->get('/track/3000',query : array('id'=>'late'),timeout : 0.05),'timed out after 0.05 seconds');
	eventually(function() use(& $cancelled) : bool {
		return $cancelled === array('gone','late');
	});
	same('home',$client->get('/')->read());
	same(1,$server->getStats()['connections']);
	same(0,$client->getStats()['streams']);
	$session = $client->getStats();
	truthy($session['pool']['total'] === 1 and $session['responses'] > 70);
	$slow = spawn(fn() : string => $client->get('/track/150',query : array('id'=>'draining'))->read());
	delay(0.03);
	$closing = async($server->close(...),2);
	same('tracked draining',$slow->await(),'Running streams finish during a graceful shutdown');
	$closing->await();
	throws(\Throwable::class,fn() : Response => $client->get('/'));
});

test('http : negotiates HTTP/2 with ALPN over TLS and falls back to HTTP/1.1',function() : void {
	$files = certificates();
	$server = httpsServer(demo());
	$base = 'https://localhost:'.$server->getPort();
	$client = secureClient(base : $base);
	$response = $client->get('/users/1');
	same(array('h2','2',true),array($response->getInfo('protocol'),$response->decode()['version'],$response->getRequest()->getUri()->isSecure()));
	$results = all(array_map(static fn(int $size) : \Closure => static fn() : int => strlen($client->get('/sized/'.$size)->read()),array(10,70000,900000,2000000,1)));
	same(array(10,70000,900000,2000000,1),$results);
	same(1,$server->getStats()['connections']);
	$legacy = secureClient(base : $base,http2 : false);
	$response = $legacy->get('/users/2');
	same(array('http/1.1','1.1'),array($response->getInfo('protocol'),$response->decode()['version']));
	same('legacy',$legacy->post('/echo',body : 'legacy')->read());
	$plain = httpsServer(demo(),http2 : false);
	$response = $client->get('https://localhost:'.$plain->getPort().'/users/3');
	same(array('http/1.1','1.1'),array($response->getInfo('protocol'),$response->decode()['version']),'The client falls back when the server only speaks HTTP/1.1');
	$error = throws(\Throwable::class,fn() : Response => httpClient(base : $base)->get('/'));
	truthy(str_contains(strtolower($error->getMessage()),'tls') or str_contains(strtolower($error->getMessage()),'certificate'),$error->getMessage());
	throws(\Throwable::class,fn() : Response => secureClient()->get('https://other.test:'.$server->getPort().'/'));
	$mutual = (new HttpServer(fn(Request $request) : string => 'client '.($request->tls['certificate']['subject']['CN'] ?? 'anonymous')))->listen('127.0.0.1',0,new TlsContext(certificateFile : $files['cert'],privateKeyFile : $files['key'],caFile : $files['ca'],verifyPeer : true,capturePeer : true));
	Suite::$servers []= $mutual;
	$identified = httpClient(tls : new TlsContext(caFile : $files['ca'],certificateFile : $files['client_cert'],privateKeyFile : $files['client_key']));
	same('client asyncio-client',$identified->get('https://localhost:'.$mutual->getPort().'/')->read());
	throws(\Throwable::class,fn() : string => secureClient()->get('https://localhost:'.$mutual->getPort().'/')->read());
});

test('http : enforces size limits , timeouts and cancellation and rejects malformed requests',function() : void {
	$router = demo();
	$router->post('/upload',fn(Request $request) : string => strval(strlen($request->text())));
	$router->post('/stream',function(Request $request) : string {
		$size = 0;
		foreach($request->getBody() as $chunk){
			$size += strlen($chunk);
		}
		return 'streamed '.$size;
	});
	$router->get('/watch',function(Request $request) use(& $watched) : string {
		try {
			delay(5);
		} catch(CancelledError $error){
			$watched = $error->getMessage();
			throw $error;
		}
		return 'never';
	});
	$errors = array();
	$server = httpServer($router,http2 : false,maxHeaderSize : 2048,maxBodySize : 10000,headerTimeout : 0.15,idleTimeout : 0.2,requestTimeout : 0.1,maxRequestsPerConnection : 3,maxRequests : 4);
	$server->on('error',function(Request $request,\Throwable $error) use(& $errors) : void {
		$errors []= get_class($error);
	});
	$port = $server->getPort();
	$base = 'http://127.0.0.1:'.$port;
	$client = httpClient(base : $base);
	$status = static fn(string $reply) : string => substr($reply,0,12);
	same('HTTP/1.1 431',$status(raw($port,"GET / HTTP/1.1\r\nHost: a\r\nX-Big: ".str_repeat('h',3000)."\r\n\r\n")));
	same('HTTP/1.1 431',$status(raw($port,"GET / HTTP/1.1\r\n".str_repeat("X-Many: 1\r\n",400)."\r\n")));
	same('HTTP/1.1 414',$status(raw(httpServer(demo(),http2 : false)->getPort(),'GET /'.str_repeat('u',9000)." HTTP/1.1\r\nHost: a\r\n\r\n")));
	same(431,$client->get('/',headers : array('x-big'=>str_repeat('h',3000)))->getStatus());
	same(array(200,'10000'),array(($response = $client->post('/upload',body : str_repeat('b',10000)))->getStatus(),$response->read()));
	same(413,$client->post('/upload',body : str_repeat('b',10001))->getStatus());
	same(413,$client->post('/stream',body : (function() : \Generator {
		for($i = 0;$i < 20;$i++){
			yield str_repeat('c',1000);
		}
	})())->getStatus(),'A chunked body is limited while it streams');
	same('streamed 9000',$client->post('/stream',body : (function() : \Generator {
		for($i = 0;$i < 9;$i++){
			yield str_repeat('c',1000);
		}
	})())->read());
	foreach(array(
		'both a length and an encoding'=>"POST /echo HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
		'two different lengths'=>"POST /echo HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\nContent-Length: 5\r\n\r\nabcde",
		'a negative length'=>"POST /echo HTTP/1.1\r\nHost: a\r\nContent-Length: -1\r\n\r\n",
		'a folded header'=>"GET / HTTP/1.1\r\nHost: a\r\nX-Fold: a\r\n b\r\n\r\n",
		'a space before the colon'=>"GET / HTTP/1.1\r\nHost : a\r\n\r\n",
		'a bare line feed in a value'=>"GET / HTTP/1.1\r\nHost: a\r\nX-A: b\nX-B: c\r\n\r\n",
		'no host'=>"GET / HTTP/1.1\r\n\r\n",
		'two hosts'=>"GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n",
		'an invalid host'=>"GET / HTTP/1.1\r\nHost: a/b@c\r\n\r\n",
		'a relative target'=>"GET index.html HTTP/1.1\r\nHost: a\r\n\r\n",
		'a missing version'=>"GET /\r\nHost: a\r\n\r\n",
		'an invalid method'=>"G(E)T / HTTP/1.1\r\nHost: a\r\n\r\n",
		'a bad chunk size'=>"POST /echo HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\nabc\r\n0\r\n\r\n",
		'a chunk without its terminator'=>"POST /echo HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabcXX0\r\n\r\n"
	) as $name => $payload){
		same('HTTP/1.1 400',$status(raw($port,$payload)),'A request with '.$name);
	}
	same('HTTP/1.1 501',$status(raw($port,"POST /echo HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: gzip, chunked\r\n\r\n0\r\n\r\n")));
	same('HTTP/1.1 505',$status(raw($port,"GET / HTTP/3.0\r\nHost: a\r\n\r\n")));
	same('HTTP/1.1 408',$status(raw($port,"GET / HTTP/1.1\r\nHost: a\r\nX-Slow: ",1)),'A header section that never ends is timed out');
	same(strval(null),raw($port,strval(null),1),'An idle connection is closed without an answer');
	$reply = raw($port,str_repeat("GET /empty HTTP/1.1\r\nHost: a\r\n\r\n",5));
	same(array(3,1),array(substr_count($reply,'HTTP/1.1 204'),substr_count($reply,'connection: close')),'A connection serves a limited number of requests');
	same(array(503,'The request took too long'),array(($response = $client->get('/slow/400'))->getStatus(),$response->read()));
	same(array(TimeoutError::class),$errors);
	$busy = all(array_map(static fn(int $index) : \Closure => static fn() : int => $client->get('/slow/60',query : array('i'=>$index))->getStatus(),range(1,7)));
	same(array(200=>4,503=>3),array_count_values($busy),'Only four requests run at once');
	same(3,$server->getStats()['rejected']);
	$started = microtime(true);
	throws(TimeoutError::class,fn() : Response => httpClient(base : $base,timeout : 0.05)->get('/slow/90'),'timed out after 0.05 seconds');
	truthy(microtime(true) - $started < (Suite::WINDOWS ? 0.2 : 0.09));
	$deferred = new DeferredCancellation;
	$pending = async(fn() : Response => $client->get('/slow/90',cancellation : $deferred));
	delay(0.02);
	$deferred->cancel();
	throws(CancelledError::class,fn() : Response => $pending->await());
	$unlimited = httpServer($router,http2 : false);
	$other = httpClient(base : 'http://127.0.0.1:'.$unlimited->getPort());
	$task = spawn(fn() : string => $other->get('/watch')->read());
	delay(0.05);
	$task->cancel();
	throws(CancelledError::class,fn() : mixed => $task->await());
	eventually(function() use(& $watched) : bool {
		return $watched === 'The client disconnected';
	},2,'A handler is cancelled when its HTTP/1.1 client goes away');
	$response = $other->get('/bytes/2000000');
	same(8192,strlen($response->getBody()->read()));
	$response->getBody()->close();
	throws(\Throwable::class,fn() : ? string => $response->getBody()->read());
	same('home',$other->get('/')->read());
	throws(HttpError::class,fn() : string => $other->get('/sized/5000')->read(100),'larger than the limit of 100 bytes');
	$truncated = serve(function(StreamSocket $socket) : void {
		$socket->read(null,2);
		$socket->write("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort");
	});
	throws(HttpError::class,fn() : string => httpClient()->get('http://127.0.0.1:'.$truncated.'/')->read(),'missing');
	$garbage = serve(function(StreamSocket $socket) : void {
		$socket->read(null,2);
		$socket->write("SMTP ready\r\n\r\n");
	});
	throws(HttpError::class,fn() : Response => httpClient()->get('http://127.0.0.1:'.$garbage.'/'),'Malformed status line');
	$flood = serve(function(StreamSocket $socket) : void {
		$socket->read(null,2);
		$socket->write("HTTP/1.1 200 OK\r\n".str_repeat('X-Pad: '.str_repeat('p',1000)."\r\n",100));
	});
	throws(HttpError::class,fn() : Response => httpClient()->get('http://127.0.0.1:'.$flood.'/'),'larger than the limit');
	throws(\InvalidArgumentException::class,fn() : Response => $client->get('ftp://example.test/'));
	throws(\InvalidArgumentException::class,fn() : Response => httpClient()->get('/relative'));
	throws(\InvalidArgumentException::class,fn() : Response => $client->get('/',headers : array('x-inject'=>"a\r\nb: c")));
	throws(\InvalidArgumentException::class,fn() : Response => $client->request("GET / HTTP/1.1\r\nX",'/'));
});

test('http : a slow request never blocks the others on either protocol',function() : void {
	$server = httpServer(demo());
	foreach(array(false,'prior') as $mode){
		$client = httpClient(base : 'http://127.0.0.1:'.$server->getPort(),http2 : $mode);
		$order = array();
		$started = microtime(true);
		$slow = async(function() use($client,& $order) : void {
			$client->get('/slow/300')->read();
			$order []= 'slow';
		});
		delay(0.01);
		for($i = 0;$i < 25;$i++){
			same('home',$client->get('/')->read());
		}
		$order []= 'fast';
		$elapsed = microtime(true) - $started;
		$slow->await();
		same(array('fast','slow'),$order);
		truthy($elapsed < 0.25,'Twenty five requests behind a slow one took '.$elapsed.' seconds');
		$ticks = 0;
		$ticker = async(function() use(& $ticks) : void {
			for($i = 0;$i < 40;$i++){
				delay(0.005);
				$ticks++;
			}
		});
		same(3000000,strlen($client->get('/bytes/3000000')->read()));
		same(200000,strlen($client->post('/echo',body : str_repeat('e',200000))->read()));
		$client->get('/slow/100')->read();
		truthy($ticks >= (Suite::WINDOWS ? 4 : 12),'The loop ticked '.$ticks.' times while requests were running');
		$ticker->await();
	}
});

test('http : routes with groups and middleware , CORS , compression , conditional requests and rate limits',function() : void {
	$trace = array();
	$layer = static function(string $name) use(& $trace) : \Closure {
		return static function(Request $request,callable $next) use($name,& $trace) : mixed {
			$trace []= $name.' in';
			$response = HttpServer::normalize($next($request));
			$trace []= $name.' out';
			return $response->addHeader('x-layers',$name);
		};
	};
	$router = new Router;
	$router->use($layer('global'));
	$router->get('/',fn() : string => 'root');
	$router->group('/api',function(Router $api) use($layer) : void {
		$api->get('/',fn() : array => array('api'=>true));
		$api->get('/items/{id:\d+}',fn(Request $request) : array => array('item'=>intval($request->getParam('id')),'route'=>$request->getAttribute('route')),$layer('route'));
		$api->group('/v2',function(Router $v2) : void {
			$v2->any('/ping',fn(Request $request) : string => 'pong '.$request->getMethod());
			$v2->get('/{name}/{rest*}',fn(Request $request) : array => $request->parameters);
		});
	},$layer('group'));
	$router->get('/text',fn() : Response => Response::text(str_repeat('compress me ',1000)));
	$router->get('/tiny',fn() : Response => Response::text('tiny'));
	$router->get('/image',fn() : Response => new Response(200,array('content-type'=>'image/png'),str_repeat('p',5000)));
	$router->get('/flow',fn() : Response => Response::stream((function() : \Generator {
		for($i = 0;$i < 50;$i++){
			yield str_repeat('stream '.$i.chr(32),100);
		}
	})(),200,array('content-type'=>'text/plain')));
	$router->get('/limited',fn() : string => 'allowed',Middleware::rateLimit(5,2));
	$router->get('/cached',fn() : Response => Response::json(array('stable'=>'content')),Middleware::conditional());
	$router->get('/secure',fn() : string => 'headers',Middleware::secure(),Middleware::headers(array('x-frame-options'=>'SAMEORIGIN','x-extra'=>'1')));
	$router->get('/deadline',function() : string {
		delay(1);
		return 'late';
	},Middleware::timeout(0.05,504));
	$router->post('/small',fn(Request $request) : string => $request->text(),Middleware::bodyLimit(10));
	$router->fallback(fn(Request $request) : Response => Response::json(array('missing'=>$request->getPath()),404));
	throws(\InvalidArgumentException::class,fn() : Router => $router->get('/bad/{id:[}',fn() : null => null));
	truthy(in_array(array('methods'=>array('GET'),'pattern'=>'/api/items/{id:\d+}'),$router->getRoutes(),true) and in_array(array('methods'=>array('*'),'pattern'=>'/api/v2/ping'),$router->getRoutes(),true));
	$server = httpServer($router,array(Middleware::cors(array('https://app.test'),exposed : array('x-layers'),credentials : true),Middleware::compress(minimum : 100)),http2 : false);
	$client = httpClient(base : 'http://127.0.0.1:'.$server->getPort(),decompress : false);
	same(array('root','global'),array(($response = $client->get('/'))->read(),$response->getHeader('x-layers')));
	same(array('global in','global out'),$trace);
	$trace = array();
	$response = $client->get('/api/items/9');
	same(array(array('item'=>9,'route'=>'/api/items/{id:\d+}'),'route, group, global'),array($response->decode(),$response->getHeader('x-layers')));
	same(array('global in','group in','route in','route out','group out','global out'),$trace);
	same(array('api'=>true),$client->get('/api')->decode());
	same(array('pong PATCH','pong GET'),array($client->patch('/api/v2/ping')->read(),$client->get('/api/v2/ping')->read()));
	same(array('name'=>'a b','rest'=>'x/y/z.txt'),$client->get('/api/v2/a%20b/x/y/z.txt')->decode());
	same(array(404,array('missing'=>'/api/items/abc'),'global'),array(($response = $client->get('/api/items/abc'))->getStatus(),$response->decode(),$response->getHeader('x-layers')));
	same(array(405,'GET, HEAD, OPTIONS'),array(($response = $client->post('/text'))->getStatus(),$response->getHeader('allow')));
	$response = $client->get('/text',headers : array('accept-encoding'=>'br, gzip;q=0.8, deflate'));
	$body = $response->read();
	same(array('gzip',null,'Accept-Encoding',str_repeat('compress me ',1000)),array($response->getHeader('content-encoding'),$response->getHeader('content-length') === strval(strlen($body)) ? null : 'mismatch',$response->getHeader('vary'),gzdecode($body)));
	truthy(strlen($body) < 500);
	$response = $client->get('/text',headers : array('accept-encoding'=>'deflate, gzip;q=0'));
	same(array('deflate',str_repeat('compress me ',1000)),array($response->getHeader('content-encoding'),zlib_decode($response->read())));
	same(array(null,12000),array(($response = $client->get('/text',headers : array('accept-encoding'=>'identity')))->getHeader('content-encoding'),strlen($response->read())));
	same(null,$client->get('/tiny',headers : array('accept-encoding'=>'gzip'))->getHeader('content-encoding'));
	same(null,$client->get('/image',headers : array('accept-encoding'=>'gzip'))->getHeader('content-encoding'));
	same(array('gzip',''),array(($response = $client->head('/text',headers : array('accept-encoding'=>'gzip')))->getHeader('content-encoding') ?? 'gzip',$response->read()));
	$response = $client->get('/flow',headers : array('accept-encoding'=>'gzip'));
	same(array('gzip','chunked',50),array($response->getHeader('content-encoding'),$response->getHeader('transfer-encoding'),substr_count(gzdecode($response->read()),'stream ') / 100));
	$automatic = httpClient(base : 'http://127.0.0.1:'.$server->getPort());
	$response = $automatic->get('/text');
	same(array(12000,null,'gzip'),array(strlen($response->read()),$response->getHeader('content-encoding'),$response->getInfo('encoding')),'The client decodes compressed bodies');
	same(50,substr_count($automatic->get('/flow')->read(),'stream ') / 100);
	$corrupt = serve(function(StreamSocket $socket) : void {
		$socket->read(null,2);
		$data = substr(gzencode(str_repeat('z',5000)),0,-12);
		$socket->write("HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: ".strlen($data)."\r\nConnection: close\r\n\r\n".$data);
	});
	throws(HttpError::class,fn() : string => httpClient()->get('http://127.0.0.1:'.$corrupt.'/')->read(),'truncated');
	$response = $client->get('/',headers : array('origin'=>'https://app.test'));
	same(array('https://app.test','true','x-layers','root'),array($response->getHeader('access-control-allow-origin'),$response->getHeader('access-control-allow-credentials'),$response->getHeader('access-control-expose-headers'),$response->read()));
	truthy(str_contains(strval($response->getHeader('vary')),'Origin'));
	same(null,$client->get('/',headers : array('origin'=>'https://evil.test'))->getHeader('access-control-allow-origin'));
	$response = $client->options('/api/items/1',headers : array('origin'=>'https://app.test','access-control-request-method'=>'DELETE','access-control-request-headers'=>'x-token'));
	same(array(204,'https://app.test','GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS','x-token','600'),array($response->getStatus(),$response->getHeader('access-control-allow-origin'),$response->getHeader('access-control-allow-methods'),$response->getHeader('access-control-allow-headers'),$response->getHeader('access-control-max-age')));
	same(403,$client->options('/',headers : array('origin'=>'https://evil.test','access-control-request-method'=>'GET'))->getStatus());
	$open = Middleware::cors();
	same(chr(42),$open(new Request('GET','http://x/',array('origin'=>'https://any.test')),fn() : string => 'ok')->getHeader('access-control-allow-origin'));
	$statuses = array();
	for($i = 0;$i < 4;$i++){
		$statuses []= ($response = $client->get('/limited'))->getStatus();
	}
	same(array(200,200,429,429),$statuses);
	same('1',$response->getHeader('retry-after'));
	delay(0.25);
	same(200,$client->get('/limited')->getStatus(),'Tokens are refilled over time');
	$response = $client->get('/cached');
	$etag = $response->getHeader('etag');
	truthy(preg_match('~^W/"[0-9a-f]{27}"$~',strval($etag)) === 1);
	same(array(304,''),array(($response = $client->get('/cached',headers : array('if-none-match'=>$etag)))->getStatus(),$response->read()));
	same(200,$client->get('/cached',headers : array('if-none-match'=>'W/"different"'))->getStatus());
	$response = $client->get('/secure');
	same(array('nosniff','SAMEORIGIN','no-referrer','max-age=31536000','1'),array($response->getHeader('x-content-type-options'),$response->getHeader('x-frame-options'),$response->getHeader('referrer-policy'),$response->getHeader('strict-transport-security'),$response->getHeader('x-extra')));
	same(array(504,'The request took too long'),array(($response = $client->get('/deadline'))->getStatus(),$response->read()));
	same(array('0123456789',413),array($client->post('/small',body : '0123456789')->read(),$client->post('/small',body : '01234567890')->getStatus()));
	same(413,$client->post('/small',body : (function() : \Generator {
		yield '0123456';
		yield '7890123';
	})())->getStatus());
	foreach(array(array(null,204),array('text','200'),array(array('a'=>1),200),array(201,201),array(new Response(202),202),array(true,200),array(1.5,200)) as list($value,$status)){
		same(intval($status),HttpServer::normalize($value)->getStatus());
	}
	same('application/json',HttpServer::normalize(array('a'=>1))->getContentType());
	same('text/html',HttpServer::normalize('<p>')->getContentType());
	same('chunk',HttpServer::normalize((function() : \Generator {
		yield 'chunk';
	})())->getBody()->buffer());
});

test('http : retries , interceptors , hooks , connection limits , batches and proxies',function() : void {
	$hits = array();
	$peak = $active = 0;
	$router = demo();
	$router->any('/flaky/{name}',function(Request $request) use(& $hits) : Response {
		$count = $hits[$request->getParam('name')] = ($hits[$request->getParam('name')] ?? 0) + 1;
		$fail = intval($request->getQuery('fail',2));
		return $count <= $fail ? Response::text('unavailable',intval($request->getQuery('status',503)),array_filter(array('retry-after'=>$request->getQuery('after')))) : Response::text('recovered after '.$count.chr(32).$request->text());
	});
	$router->get('/gauge',function() use(& $peak,& $active) : string {
		$peak = max($peak,++$active);
		delay(0.03);
		$active--;
		return 'measured';
	});
	$server = httpServer($router,http2 : false);
	$port = $server->getPort();
	$base = 'http://127.0.0.1:'.$port;
	$client = httpClient(base : $base,retries : 3,retryDelay : 0.01,maxConnections : 3);
	$events = array();
	$client->on('retry',function(Request $request,\Throwable $error,int $attempt) use(& $events) : void {
		$events []= 'retry '.$attempt.chr(32).$error->getCode();
	})->on('request',function(Request $request) use(& $events) : void {
		$events []= 'request '.$request->getUri()->path;
	})->on('response',function(Request $request,Response $response) use(& $events) : void {
		$events []= 'response '.$response->getStatus();
	})->on('error',function(Request $request,\Throwable $error) use(& $events) : void {
		$events []= 'error '.get_class($error);
	});
	same('recovered after 3 ',$client->get('/flaky/get')->read());
	same(array('request /flaky/get','retry 1 503','retry 2 503','response 200'),$events);
	same(2,$client->getStats()['retries']);
	same(array(503,1),array($client->post('/flaky/post',body : 'x')->getStatus(),$hits['post']),'Requests that are not idempotent are not retried');
	same('recovered after 3 again',$client->put('/flaky/put',body : 'again')->read());
	same(array(503,4),array($client->get('/flaky/never',query : array('fail'=>99))->getStatus(),$hits['never']));
	same(array(500,1),array($client->get('/flaky/error',query : array('status'=>500))->getStatus(),$hits['error']));
	$started = microtime(true);
	same('recovered after 2 ',$client->get('/flaky/after',query : array('fail'=>1,'status'=>429,'after'=>1))->read());
	truthy(microtime(true) - $started >= 0.95,'The retry after header is honoured');
	same(array(503,1),array($client->get('/flaky/off',retries : 0)->getStatus(),$hits['off']));
	same(503,$client->put('/flaky/stream',body : (function() : \Generator {
		yield 'once';
	})())->getStatus());
	same(1,$hits['stream'],'A body that can not be replayed is not retried');
	throws(\InvalidArgumentException::class,fn() : Client => $client->on('unknown',fn() : null => null));
	$drops = 0;
	$dropper = serve(function(StreamSocket $socket) use(& $drops) : void {
		while(true){
			$request = $socket->read(null,5);
			if($request === false or $request === strval(null)){
				return;
			}
			if(++$drops % 2 === 0){
				return;
			}
			$socket->write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
		}
	});
	$stale = httpClient(base : 'http://127.0.0.1:'.$dropper,retries : 0);
	same(array('ok','ok','ok'),array($stale->get('/')->read(),$stale->post('/',body : 'x')->read(),$stale->get('/')->read()),'A request on a stale connection is sent again once');
	truthy($stale->getStats()['retries'] >= 1);
	$refused = serve(fn(StreamSocket $socket) : bool => $socket->close());
	$events = array();
	$giving = httpClient(retries : 2,retryDelay : 0.01)->on('retry',function() use(& $events) : void {
		$events []= 'retry';
	});
	throws(HttpError::class,fn() : Response => $giving->get('http://127.0.0.1:'.$refused.'/'),'without sending a response');
	same(array('retry','retry'),$events);
	throws(\Throwable::class,fn() : Response => httpClient(retries : 1,retryDelay : 0.01,connectTimeout : 0.2)->get('http://nowhere.test:9/'),'127.0.0.2');
	$order = array();
	$intercepted = httpClient(base : $base,interceptors : array(function(Request $request,callable $next) use(& $order) : Response {
		$order []= 'first in';
		$response = $next($request->setHeader('x-custom','from interceptor'));
		$order []= 'first out';
		return $response->setHeader('x-seen','yes');
	}));
	$intercepted->intercept(function(Request $request,callable $next) use(& $order) : Response {
		$order []= 'second in';
		if($request->getUri()->path === '/blocked'){
			return Response::text('short circuit',403);
		}
		return $next($request);
	});
	$response = $intercepted->get('/landing-not-here');
	same(array('first in','second in','first out'),$order);
	same(array(404,'yes'),array($response->getStatus(),$response->getHeader('x-seen')));
	same('from interceptor',$intercepted->get('/headers')->decode()['x-custom'][0]);
	same(array(403,'short circuit'),array(($response = $intercepted->get('/blocked'))->getStatus(),$response->read()));
	$results = all(array_map(static fn(int $index) : \Closure => static fn() : string => $client->get('/gauge',query : array('i'=>$index))->read(),range(1,12)));
	same(array(12,3),array(count($results),$peak),'The pool limits connections per host');
	truthy($client->getStats()['pool']['waited'] > 0 and $client->getStats()['pool']['total'] <= 3);
	$peak = 0;
	$batch = $client->batch(array('a'=>'/gauge','b'=>new Request('GET',$base.'/users/5'),'c'=>array('POST','/echo','body'=>'batched'),'d'=>'http://nowhere.test:9/','e'=>'/status/404'),2);
	same(array('a','b','c','d','e'),array_keys($batch));
	same(array('measured',5,'batched',404),array($batch['a']->read(),$batch['b']->decode()['id'],$batch['c']->read(),$batch['e']->getStatus()));
	truthy($batch['d'] instanceof \Throwable);
	$limited = httpClient(base : $base,limiter : new RateLimiter(20,1));
	$started = microtime(true);
	for($i = 0;$i < 5;$i++){
		$limited->get('/')->read();
	}
	truthy(microtime(true) - $started >= 0.18,'The limiter spaces requests out');
	$defaults = httpClient(base : $base.'/users/',headers : array('x-api-key'=>'k','user-agent'=>'Custom/1.0'));
	same(7,$defaults->get('7')->decode()['id']);
	$headers = $defaults->get('/headers',headers : array('x-extra'=>'1'))->decode();
	same(array(array('k'),array('Custom/1.0'),array('1'),array('*/*'),array('gzip, deflate'),array('127.0.0.1:'.$port)),array($headers['x-api-key'],$headers['user-agent'],$headers['x-extra'],$headers['accept'],$headers['accept-encoding'],$headers['host']));
	$xml = httpClient(base : $base,serializers : array('application/xml'=>array(fn(array $data) : string => '<v>'.implode(chr(44),$data).'</v>',fn(string $text) : array => explode(chr(44),strip_tags($text)))));
	$response = $xml->post('/echo',body : array('a','b'),headers : array('content-type'=>'application/xml'));
	same(array('<v>a,b</v>','application/xml'),array($response->read(),$response->getHeader('x-type')));
	throws(\InvalidArgumentException::class,fn() : Response => $xml->post('/echo',body : array('a'),headers : array('content-type'=>'application/unknown')));
	$log = array();
	$proxy = httpProxy('agent:secret',$log);
	$secure = httpsServer(demo());
	$tunnelled = secureClient(proxy : 'http://agent:secret@127.0.0.1:'.$proxy);
	$response = $tunnelled->get('https://localhost:'.$secure->getPort().'/users/3');
	same(array(3,'h2'),array($response->decode()['id'],$response->getInfo('protocol')));
	same(array('http localhost:'.$secure->getPort()),$log,'HTTPS requests are tunnelled through the proxy with CONNECT');
	throws(\Throwable::class,fn() : Response => secureClient(proxy : 'http://agent:wrong@127.0.0.1:'.$proxy)->get('https://localhost:'.$secure->getPort().'/'),'requires authentication');
	$forwarded = array();
	$forward = httpServer(function(Request $request) use(& $forwarded,$port) : Response {
		$forwarded []= array($request->getMethod(),strval($request->getUri()),$request->getHeader('proxy-authorization'));
		$upstream = httpClient()->request($request->getMethod(),strval($request->getUri()->with(host : '127.0.0.1',port : $port)),body : $request->text());
		return new Response($upstream->getStatus(),array('content-type'=>strval($upstream->getHeader('content-type')),'via'=>'1.1 test'),$upstream->read());
	},http2 : false);
	$through = httpClient(proxy : 'http://agent:secret@127.0.0.1:'.$forward->getPort());
	$response = $through->get('http://app.asyncio.test:'.$port.'/users/8',query : array('via'=>'proxy'));
	same(array(8,'1.1 test'),array($response->decode()['id'],$response->getHeader('via')));
	same(array(array('GET','http://app.asyncio.test:'.$port.'/users/8?via=proxy','Basic '.base64_encode('agent:secret'))),$forwarded,'Plain requests are sent to the proxy in absolute form');
	same('via proxy',$through->post('http://app.asyncio.test:'.$port.'/echo',body : 'via proxy')->read());
	same(1,$through->getStats()['pool']['created']);
});

test('http : upgrades to WebSocket and exchanges text , binary , fragmented and control frames',function() : void {
	$events = array();
	$router = demo();
	$router->websocket('/ws',function(WebSocket $socket,Request $request) use(& $events) : void {
		$events []= 'open '.$socket->protocol.chr(32).$request->getQuery('room');
		foreach($socket as $message){
			if($message === 'close me'){
				$socket->close(4001,'requested');
				break;
			} else if($message === 'ping me'){
				async(fn() : null => $socket->send('rtt '.intval($socket->ping('probe') < 1)));
			} else if($message === 'fragments'){
				$socket->send(str_repeat('f',5000),false,700);
			} else {
				$socket->send($socket->isBinary() ? strrev($message) : 'echo '.$message,$socket->isBinary());
			}
		}
		$events []= 'close '.$socket->getCloseCode().chr(32).$socket->getCloseReason();
	},array('chat.v2','chat.v1'),maxMessageSize : 200000);
	$router->websocket('/restricted',fn(WebSocket $socket) : null => null,origins : array('https://app.test'));
	$server = httpServer($router);
	$base = 'ws://127.0.0.1:'.$server->getPort();
	$client = httpClient();
	$socket = $client->websocket($base.'/ws?room=lobby',array('chat.v1','chat.v2'));
	same('chat.v2',$socket->protocol);
	$socket->send('hello');
	same(array('echo hello',false),array($socket->receive(2),$socket->isBinary()));
	$socket->send('سلام 🌍');
	same('echo سلام 🌍',$socket->receive(2));
	$binary = random_bytes(70000);
	$socket->send($binary,true);
	same(array(strrev($binary),true),array($socket->receive(2),$socket->isBinary()));
	$socket->send(str_repeat('m',150000),false,4096);
	same(150005,strlen($socket->receive(2)),'A fragmented message is reassembled');
	$socket->send('fragments');
	same(str_repeat('f',5000),$socket->receive(2));
	$socket->send(strval(null));
	same('echo ',$socket->receive(2));
	$socket->sendJson(array('k'=>'v'));
	same('echo {"k":"v"}',$socket->receive(2));
	$socket->send('ping me');
	same('rtt 1',$socket->receive(2),'The client answers pings while it reads');
	$reader = async(fn() : ? string => $socket->receive(2));
	truthy($socket->ping('from client',2) < 1);
	$socket->send('after ping');
	same('echo after ping',$reader->await());
	throws(TimeoutError::class,fn() : ? string => $client->websocket($base.'/ws')->receive(0.05));
	$socket->send('close me');
	same(array(null,4001,'requested',true),array($socket->receive(2),$socket->getCloseCode(),$socket->getCloseReason(),$socket->isClosed()));
	throws(\Throwable::class,fn() : null => $socket->send('too late'),'closed');
	truthy($socket->getStats()['messagesIn'] === 9 and $socket->getStats()['bytesOut'] > 220000);
	$second = $client->websocket($base.'/ws');
	same(null,$second->protocol);
	$second->send('bye');
	same('echo bye',$second->receive(2));
	$second->close(1001,'going away');
	eventually(function() use(& $events) : bool {
		return in_array('close 1001 going away',$events,true);
	});
	truthy(in_array('open chat.v2 lobby',$events,true) and in_array('close 4001 requested',$events,true));
	$large = $client->websocket($base.'/ws');
	$large->send(str_repeat('x',200001));
	same(array(null,1009),array($large->receive(2),$large->getCloseCode()),'A message over the limit closes the connection');
	$error = throws(HttpError::class,fn() : WebSocket => $client->websocket($base.'/users/1'),'did not accept');
	same(200,$error->getStatus());
	same(403,throws(HttpError::class,fn() : WebSocket => $client->websocket($base.'/restricted',headers : array('origin'=>'https://evil.test')))->getStatus());
	$allowed = $client->websocket($base.'/restricted',headers : array('origin'=>'https://app.test'));
	same(null,$allowed->receive(2));
	$handshake = "GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: keep-alive, Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";
	$reply = raw($server->getPort(),str_replace('Version: 13','Version: 8',$handshake),1);
	truthy(str_starts_with($reply,'HTTP/1.1 426') and str_contains($reply,'sec-websocket-version: 13'));
	same('HTTP/1.1 400',substr(raw($server->getPort(),str_replace('dGhlIHNhbXBsZSBub25jZQ==','short',$handshake),1),0,12));
	$frame = static fn(int $first,string $payload,bool $masked = true) : string => chr($first).chr(($masked ? 0x80 : 0) | strlen($payload)).($masked ? 'mask'.($payload ^ str_pad(strval(null),strlen($payload),'mask')) : $payload);
	$reply = raw($server->getPort(),$handshake.$frame(0x81,'raw'),1);
	truthy(str_contains($reply,"HTTP/1.1 101 Switching Protocols\r\n") and str_contains($reply,'sec-websocket-accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=') and str_ends_with($reply,chr(0x81).chr(8).'echo raw'));
	foreach(array('an unmasked frame'=>$frame(0x81,'plain',false),'reserved bits'=>$frame(0xC1,'rsv'),'an unknown opcode'=>$frame(0x83,'op'),'a fragmented ping'=>$frame(0x09,'ping'),'a stray continuation'=>$frame(0x80,'cont'),'invalid UTF-8'=>$frame(0x81,chr(0xff).chr(0xfe)),'an invalid close code'=>$frame(0x88,pack('n',1005))) as $name => $payload){
		$reply = raw($server->getPort(),$handshake.$payload,1);
		$closing = substr($reply,strpos($reply,"\r\n\r\n") + 4);
		same(array(0x88,$name === 'invalid UTF-8' ? 1007 : 1002),array(ord($closing[0] ?? chr(0)),unpack('n',substr($closing,2,2).chr(0).chr(0))[1]),'A client that sends '.$name.' is closed');
	}
	$secure = httpsServer($router);
	$encrypted = secureClient()->websocket('wss://localhost:'.$secure->getPort().'/ws');
	$encrypted->send('over tls');
	same('echo over tls',$encrypted->receive(2));
	$encrypted->close();
	same(1000,$encrypted->getCloseCode());
});

test('http : WebSocket accepts a plain socket and reads and writes like a stream',function() : void {
	$failures = array();
	$port = serve(function(StreamSocket $client) use(& $failures) : void {
		try {
			$socket = WebSocket::accept($client,array('binary'),headers : array('x-served-by'=>'asyncio'));
		} catch(HttpError $error){
			$failures []= $error->getStatus();
			return;
		}
		while(is_string($chunk = $socket->read(4,2))){
			$socket->write(strtoupper($chunk));
		}
		$failures []= $socket->getCloseCode();
	});
	$socket = WebSocket::connect('ws://127.0.0.1:'.$port.'/stream',array('binary'),client : httpClient());
	same('binary',$socket->protocol);
	same(10,$socket->write('abcdefghij',2));
	same('ABCD',$socket->read(null,2));
	same(array('EFG','H','IJ'),array($socket->read(3,2),$socket->read(3,2),$socket->read(3,2)),'A read hands out a message piece by piece');
	same($port,$socket->getPeerName()['port'],'Unknown methods go to the socket');
	$binary = random_bytes(70000);
	$socket->send(strval(null),true);
	same(70000,$socket->write($binary));
	$echo = strval(null);
	while(strlen($echo) < 70000){
		$echo .= $socket->read(1 << 15,2);
	}
	truthy($echo === strtoupper($binary) and $socket->isBinary());
	throws(TimeoutError::class,fn() : string | false => $socket->read(null,0.05));
	$socket->close(1001,'done');
	same(array(false,false),array($socket->read(null,1),$socket->write('late')));
	$reply = raw($port,"GET /stream HTTP/1.1\r\nHost: a\r\n\r\n",1);
	truthy(str_starts_with($reply,'HTTP/1.1 400') and str_contains($reply,'A WebSocket handshake was expected'));
	$reply = raw($port,"GET /stream HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",0.3);
	truthy(str_starts_with($reply,'HTTP/1.1 101') and str_contains($reply,'x-served-by: asyncio') and str_contains($reply,'sec-websocket-accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo='));
	eventually(function() use(& $failures) : bool {
		return count($failures) === 3;
	});
	same(array(400,1001,1006),array(min($failures),$failures[0],max($failures)));
});

test('http : interoperates with curl and node over HTTP/1.1 and HTTP/2',function() : void {
	$curl = strval(Process::find('curl'));
	$node = strval(Process::find('node'));
	($curl !== strval(null) or $node !== strval(null)) || skip('Neither curl nor node is installed');
	function_exists('proc_open') || skip('The proc_open function is disabled');
	$files = certificates();
	$run = static function(array $command,float $timeout = 15) : array {
		$result = Process::run($command,timeout : $timeout);
		return array($result->stdout,$result->stderr,$result->code);
	};
	$server = httpServer(demo());
	$secure = httpsServer(demo());
	$plain = 'http://127.0.0.1:'.$server->getPort();
	$tls = 'https://localhost:'.$secure->getPort();
	$trust = array('--cacert',$files['ca'],...(Suite::WINDOWS ? array('--ssl-no-revoke') : array()));
	if($curl !== strval(null)){
		$features = $run(array($curl,'--version'))[0];
		same(array('{"id":1,"query":{"a":"b"},"version":"1.1","client":"127.0.0.1"}',0),array_values(array_diff_key($run(array($curl,'-s','--http1.1',$plain.'/users/1?a=b')),array(1=>true))));
		same('curl upload',$run(array($curl,'-s','--http1.1','-X','PUT','-H','Transfer-Encoding: chunked','-d','curl upload',$plain.'/echo'))[0]);
		list($output,$errors) = $run(array($curl,'-sS','--http1.1',...$trust,$tls.'/'));
		same('home',$output,'curl over TLS '.$errors);
		if(str_contains($features,'HTTP2')){
			same('{"id":2,"query":[],"version":"2","client":"127.0.0.1"}',$run(array($curl,'-s','--http2-prior-knowledge',$plain.'/users/2'))[0]);
			same('{"id":3,"query":[],"version":"2","client":"127.0.0.1"}',$run(array($curl,'-s','--http2',...$trust,$tls.'/users/3'))[0]);
			$payload = tempnam(sys_get_temp_dir(),'curl');
			file_put_contents($payload,$data = random_bytes(2500000));
			list($output,$errors,$code) = $run(array($curl,'-s','--http2-prior-knowledge','--data-binary',chr(64).$payload,'-H','Content-Type: application/octet-stream',$plain.'/echo'));
			unlink($payload);
			same(array(0,md5($data)),array($code,md5($output)),'A large upload and download through curl over HTTP/2 '.$errors);
			same(5000000,strlen($run(array($curl,'-s','--http2',...$trust,$tls.'/bytes/5000000'))[0]));
			list($output) = $run(array($curl,'-s','--http2-prior-knowledge','-Z',$plain.'/slow/100',$plain.'/slow/101',$plain.'/slow/102'));
			truthy(str_contains($output,'slept 100') and str_contains($output,'slept 101') and str_contains($output,'slept 102'));
			same('204',$run(array($curl,'-s','-o',Suite::WINDOWS ? 'NUL' : '/dev/null','-w','%{http_code}','--http2-prior-knowledge',$plain.'/empty'))[0]);
		}
	}
	if($node !== strval(null)){
		$script = tempnam(sys_get_temp_dir(),'node');
		file_put_contents($script,<<<'JS'
		const http = require('http');
		const http2 = require('http2');
		const fs = require('fs');
		const handler = (request,response) => {
			const chunks = [];
			request.on('data',chunk => chunks.push(chunk));
			request.on('end',() => {
				const body = Buffer.concat(chunks);
				if(request.url === '/big'){
					response.writeHead(200,{'content-type':'application/octet-stream'});
					response.end(Buffer.alloc(3000000,'n'));
				} else if(request.url === '/trailers'){
					response.writeHead(200,{'trailer':'x-end'});
					response.write('with ');
					response.addTrailers({'x-end':'done'});
					response.end('trailers');
				} else {
					response.writeHead(200,{'content-type':'application/json','set-cookie':['a=1; Path=/','b=2; Path=/']});
					response.end(JSON.stringify({method:request.method,url:request.url,version:request.httpVersion,length:body.length,type:request.headers['content-type'] || null,cookie:request.headers['cookie'] || null}));
				}
			});
		};
		const plain = http.createServer(handler).listen(0,'127.0.0.1');
		const secure = http2.createSecureServer({key:fs.readFileSync(process.argv[2]),cert:fs.readFileSync(process.argv[3]),allowHTTP1:true},handler).listen(0,'127.0.0.1');
		const clear = http2.createServer(handler).listen(0,'127.0.0.1');
		setTimeout(() => console.log(JSON.stringify([plain.address().port,secure.address().port,clear.address().port])),100);
		setTimeout(() => process.exit(0),15000);
		JS);
		$process = Process::start(array($node,$script,$files['key'],$files['cert']),stdin : 'null',stderr : 'null');
		try {
			try {
				$line = strval($process->getStdout()->readLine(1 << 16,8));
			} catch(TimeoutError){
				$line = strval(null);
			}
			$ports = json_decode($line,true);
			is_array($ports) || skip('The node test server did not start');
			$client = secureClient();
			$data = $client->post('http://127.0.0.1:'.$ports[0].'/one?x=1',json : array('k'=>'v'))->decode();
			same(array('POST','/one?x=1','1.1',9,'application/json',null),array_values($data));
			same('a=1; b=2',$client->get('http://127.0.0.1:'.$ports[0].'/two')->decode()['cookie']);
			$response = $client->get('https://localhost:'.$ports[1].'/three');
			same(array('h2','2.0'),array($response->getInfo('protocol'),$response->decode()['version']));
			$results = all(array_map(static fn(int $index) : \Closure => static fn() : int => $client->put('https://localhost:'.$ports[1].'/item/'.$index,body : str_repeat('u',$index * 50000))->decode()['length'],range(1,8)));
			same(array(50000,100000,150000,200000,250000,300000,350000,400000),array_values($results));
			same(md5(str_repeat('n',3000000)),md5($client->get('https://localhost:'.$ports[1].'/big')->read()));
			$response = $client->get('https://localhost:'.$ports[1].'/trailers');
			same(array('with trailers',array('x-end'=>'done')),array($response->read(),$response->getTrailers()));
			$legacy = secureClient(http2 : false);
			same('1.1',$legacy->get('https://localhost:'.$ports[1].'/four')->decode()['version']);
			$response = $legacy->get('http://127.0.0.1:'.$ports[0].'/trailers');
			same(array('with trailers',array('x-end'=>'done')),array($response->read(),$response->getTrailers()));
			$prior = httpClient(http2 : 'prior');
			same('2.0',$prior->post('http://127.0.0.1:'.$ports[2].'/five',body : 'clear')->decode()['version']);
			same(3000000,strlen($prior->get('http://127.0.0.1:'.$ports[2].'/big')->read()));
		} finally {
			$process->kill();
			unlink($script);
		}
	}
});

?>