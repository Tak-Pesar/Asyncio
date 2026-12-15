<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\CompositeCancellation;

use Tak\Asyncio\Dns\Resolver;

use Tak\Asyncio\Sync\Mutex;

use Tak\Asyncio\Sync\Semaphore;

use Tak\Asyncio\Sync\RateLimiter;

use Tak\Asyncio\Socket\Pool;

use Tak\Asyncio\Socket\Proxy;

use Tak\Asyncio\Socket\Connector;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Socket\ConnectError;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\settle;

final class Client {
	private Connector $connector;
	private ? Connector $direct = null;
	private ? Proxy $forward = null;
	private Pool $pool;
	private \WeakMap $meta;
	private array $sessions = array();
	private array $protocols = array();
	private array $locks = array();
	private ? CookieJar $jar;
	private Headers $headers;
	private ? Uri $base;
	private array $hooks = array();
	private array $serializers;
	private bool $closed = false;
	private array $stats = array('requests'=>0,'responses'=>0,'errors'=>0,'redirects'=>0,'retries'=>0);

	public function __construct(? Connector $connector = null,? Resolver $resolver = null,private readonly ? TlsContext $tls = null,private readonly float $timeout = 30,private readonly float $connectTimeout = 10,float $idleTimeout = 60,private readonly float $readTimeout = 60,private readonly int $redirects = 10,CookieJar | bool $cookies = true,iterable $headers = array(),private readonly ? Auth $auth = null,Proxy | string | array | null $proxy = null,private readonly int $maxConnections = 8,int $maxTotal = 256,private readonly int $maxStreams = 100,private readonly string | bool $http2 = true,private readonly bool $decompress = true,private readonly int $retries = 0,private readonly float $retryDelay = 0.2,private readonly ? RateLimiter $limiter = null,private array $interceptors = array(),Uri | string | null $base = null,private readonly int $maxHeaderSize = 65536,private readonly int $window = 1 << 20,array $serializers = array(),string $userAgent = 'Asyncio'){
		if(is_null($connector)){
			$proxies = array_map(static fn(Proxy | string $hop) : Proxy => is_string($hop) ? Proxy::parse($hop) : $hop,is_array($proxy) ? $proxy : array_filter(array($proxy)));
			$this->connector = new Connector($resolver,$connectTimeout,$proxies);
			if(count($proxies) === 1 and in_array($proxies[0]->scheme,array('http','https'),true)){
				$this->forward = $proxies[0];
				$this->direct = new Connector($resolver,$connectTimeout);
			}
		} else {
			$this->connector = $connector;
		}
		$this->meta = new \WeakMap;
		$reference = \WeakReference::create($this);
		$this->pool = new Pool(static fn(string $key,? Cancellation $cancellation = null) : Connection => $reference->get()->open($key,$cancellation),$maxConnections,$maxTotal,$idleTimeout,static fn(Connection $connection) : bool => $connection->isClosed() === false and $connection->buffered() === 0 and $connection->getSocket()->checkLiveness());
		$this->jar = $cookies instanceof CookieJar ? $cookies : ($cookies ? new CookieJar : null);
		$this->headers = Headers::from($headers)->default('user-agent',$userAgent)->default('accept','*/*');
		$this->base = is_null($base) ? null : Uri::parse($base);
		$this->serializers = $serializers + array(
			'application/json'=>array(static fn(mixed $data) : string => json_encode($data,JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE),static fn(string $data) : mixed => json_decode($data,true,512,JSON_THROW_ON_ERROR | JSON_BIGINT_AS_STRING)),
			'application/x-www-form-urlencoded'=>array(static fn(mixed $data) : string => Uri::buildQuery((array) $data),static fn(string $data) : array => Uri::parseQuery($data)),
			'text/plain'=>array(strval(...),strval(...))
		);
	}
	public function on(string $event,callable $callback) : self {
		if(in_array($event,array('request','response','error','redirect','retry'),true) === false){
			throw new \InvalidArgumentException('Unknown client event '.$event);
		}
		$this->hooks[$event] []= $callback;
		return $this;
	}
	public function intercept(callable $interceptor) : self {
		$this->interceptors []= $interceptor;
		return $this;
	}
	private function emit(string $event,mixed ...$arguments) : void {
		foreach($this->hooks[$event] ?? array() as $callback){
			$callback(...$arguments);
		}
	}
	public function request(Request | string $method,Uri | string | null $uri = null,Headers | iterable $headers = array(),mixed $body = null,? Cancellation $cancellation = null,array $query = array(),mixed $json = null,? array $form = null,Multipart | array | null $multipart = null,? float $timeout = null,? int $redirects = null,Auth | false | null $auth = null,? \Closure $progress = null,? int $retries = null,array $attributes = array()) : Response {
		if($this->closed){
			throw new ClosedError('The HTTP client is closed');
		}
		if($method instanceof Request){
			$request = $method;
			foreach($this->headers->toArray() as $name => $values){
				$request->hasHeader($name) || $request->setHeader($name,$values);
			}
		} else {
			$target = Uri::parse($uri ?? strval(null));
			$target = is_null($this->base) ? $target : $this->base->resolve($target);
			$request = new Request($method,empty($query) ? $target : $target->withQuery($query),(clone $this->headers)->merge($headers));
			if(is_null($json) === false){
				$request->getHeaders()->default('content-type','application/json');
				$request->setBody(call_user_func($this->serializers['application/json'][0],$json));
			} else if(is_null($form) === false){
				$request->getHeaders()->default('content-type','application/x-www-form-urlencoded');
				$request->setBody(Uri::buildQuery($form));
			} else if(is_null($multipart) === false){
				$multipart = $multipart instanceof Multipart ? $multipart : new Multipart($multipart);
				$request->setHeader('content-type',$multipart->getContentType());
				$request->setBody($multipart->toBody());
			} else if(is_array($body) or (is_object($body) and $body instanceof Body === false and $body instanceof \Stringable === false and $body instanceof \Closure === false and $body instanceof \Traversable === false)){
				$type = Headers::parameters(strval($request->getHeaders()->default('content-type','application/json')->first('content-type')))[0] ?? strval(null);
				if(isset($this->serializers[$type]) === false){
					throw new \InvalidArgumentException('There is no serializer for the content type '.$type);
				}
				$request->setBody(call_user_func($this->serializers[$type][0],$body));
			} else {
				$request->setBody($body);
			}
		}
		if($request->getUri()->isAbsolute() === false or in_array($request->getUri()->scheme,array('http','https'),true) === false){
			throw new \InvalidArgumentException('The request needs an absolute http or https URI');
		}
		$request->attributes += array_filter(array('timeout'=>$timeout,'redirects'=>$redirects,'auth'=>$auth,'progress'=>$progress,'retries'=>$retries),static fn(mixed $value) : bool => is_null($value) === false) + $attributes;
		$handler = fn(Request $request) : Response => $this->send($request,$cancellation);
		foreach(array_reverse($this->interceptors) as $interceptor){
			$handler = static fn(Request $request) : Response => $interceptor($request,$handler);
		}
		return $handler($request);
	}
	public function get(Uri | string $uri,mixed ...$options) : Response {
		return $this->request('GET',$uri,...$options);
	}
	public function head(Uri | string $uri,mixed ...$options) : Response {
		return $this->request('HEAD',$uri,...$options);
	}
	public function post(Uri | string $uri,mixed ...$options) : Response {
		return $this->request('POST',$uri,...$options);
	}
	public function put(Uri | string $uri,mixed ...$options) : Response {
		return $this->request('PUT',$uri,...$options);
	}
	public function patch(Uri | string $uri,mixed ...$options) : Response {
		return $this->request('PATCH',$uri,...$options);
	}
	public function delete(Uri | string $uri,mixed ...$options) : Response {
		return $this->request('DELETE',$uri,...$options);
	}
	public function options(Uri | string $uri,mixed ...$options) : Response {
		return $this->request('OPTIONS',$uri,...$options);
	}
	public function batch(iterable $requests,int $concurrency = 10,? Cancellation $cancellation = null,int $limit = 0) : array {
		$operations = array();
		foreach($requests as $key => $item){
			$operations[$key] = fn() : Response => (match(true){
				$item instanceof Request => $this->request($item,cancellation : $cancellation),
				is_array($item) => $this->request(...$item + array('cancellation'=>$cancellation)),
				default => $this->request('GET',$item,cancellation : $cancellation)
			})->buffer($limit);
		}
		$semaphore = new Semaphore(max(1,$concurrency));
		list($errors,$responses) = settle(array_map(static fn(\Closure $operation) : \Closure => static fn() : Response => $semaphore->use($operation,-1,$cancellation),$operations),$cancellation);
		return array_replace(array_fill_keys(array_keys($operations),null),$errors + $responses);
	}
	public function download(Uri | string $uri,string $path,mixed ...$options) : Response {
		$response = $this->request('GET',$uri,...$options)->throw();
		$response->info['saved'] = $response->getBody()->save($path,$options['cancellation'] ?? null);
		return $response;
	}
	private function send(Request $request,? Cancellation $cancellation) : Response {
		$this->stats['requests']++;
		$limit = intval($request->getAttribute('redirects',$this->redirects));
		$auth = $request->getAttribute('auth',$this->auth);
		$auth = $auth instanceof Auth ? $auth : null;
		$origin = $request->getUri()->getOrigin();
		$progress = $request->getAttribute('progress');
		$previous = null;
		$hops = $challenges = 0;
		$started = microtime(true);
		try {
			$this->limiter?->acquire(1,-1,$cancellation);
			while(true){
				$uri = $request->getUri();
				$trusted = $uri->getOrigin() === $origin;
				$request->getHeaders()->default('host',$uri->getAuthority());
				if($this->decompress and function_exists('inflate_init')){
					$request->getHeaders()->default('accept-encoding','gzip, deflate');
				}
				$carried = $request->getAttribute('cookie');
				if(is_null($carried)){
					$carried = strval($request->getHeader('cookie'));
					$request->setAttribute('cookie',$carried);
				}
				$cookies = array_filter(array($trusted ? $carried : null,$this->jar?->header($uri)));
				empty($cookies) ? $request->removeHeader('cookie') : $request->setHeader('cookie',implode('; ',$cookies));
				if($trusted and is_null($auth) === false and $challenges === 0 and $request->hasHeader($auth->proxy ? 'proxy-authorization' : 'authorization') === false){
					$auth->apply($request);
				}
				if(is_null($progress) === false){
					$request->getBody()->onProgress(static fn(int $bytes,? int $total) : mixed => $progress('upload',$bytes,$total));
				}
				$this->emit('request',$request);
				$response = $this->attempt($request,$cancellation);
				$response->previous = $previous;
				$this->jar?->capture($uri,$response);
				$status = $response->getStatus();
				if($trusted and is_null($auth) === false and $status === ($auth->proxy ? 407 : 401) and $challenges < 2 and $request->getBody()->isReplayable() and $auth->challenge($request,$response)){
					$challenges++;
					$response->getBody()->discard(1 << 16,$cancellation);
					$request->getBody()->rewind();
					continue;
				}
				if($response->isRedirect() === false or $limit === 0){
					break;
				} else if($hops >= $limit){
					$response->getBody()->close();
					throw new HttpError('The request was redirected more than '.$limit.' times',0,null,false,$response);
				}
				try {
					$location = $uri->resolve(strval($response->getHeaders()->first('location')));
				} catch(\InvalidArgumentException){
					break;
				}
				if(in_array($location->scheme,array('http','https'),true) === false or $location->host === strval(null)){
					break;
				}
				$method = $request->getMethod();
				$rewrite = (($status === 303 and $method !== 'HEAD' and $method !== 'GET') or (in_array($status,array(301,302),true) and $method === 'POST'));
				if($rewrite === false and $request->getBody()->rewind() === false){
					break;
				}
				$response->getBody()->discard(1 << 16,$cancellation);
				$next = clone $request;
				$next->setUri($location->fragment === strval(null) ? $location->with(fragment : $uri->fragment) : $location);
				$next->removeHeader('host','cookie');
				if($rewrite){
					$next->setMethod('GET')->setBody(null)->removeHeader('content-type','content-length','content-encoding','content-language','content-location','transfer-encoding','expect');
				}
				if($location->getOrigin() !== $uri->getOrigin()){
					$next->removeHeader('authorization','proxy-authorization');
				}
				$challenges = 0;
				$hops++;
				$this->stats['redirects']++;
				$this->emit('redirect',$request,$response,$next);
				$previous = $response;
				$request = $next;
			}
		} catch(\Throwable $error){
			$this->stats['errors']++;
			$this->emit('error',$request,$error);
			throw $error;
		}
		$this->stats['responses']++;
		$response->info += array('duration'=>microtime(true) - $started,'redirects'=>$hops,'uri'=>strval($request->getUri()));
		if(is_null($progress) === false){
			$response->getBody()->onProgress(static fn(int $bytes,? int $total) : mixed => $progress('download',$bytes,$total));
		}
		$serializers = $this->serializers;
		$response->decoder = static function(Response $response,int $limit) use($serializers) : mixed {
			$type = strval($response->getContentType());
			$type = isset($serializers[$type]) ? $type : (str_ends_with($type,'+json') ? 'application/json' : $type);
			if(isset($serializers[$type]) === false){
				throw new HttpError('There is no serializer for the content type '.$type);
			}
			try {
				return call_user_func($serializers[$type][1],$response->read($limit));
			} catch(\JsonException $error){
				throw new HttpError('The response is not valid JSON , '.$error->getMessage(),0,$error);
			}
		};
		$this->emit('response',$request,$response);
		return $response;
	}
	private function attempt(Request $request,? Cancellation $cancellation) : Response {
		$retries = intval($request->getAttribute('retries',$this->retries));
		$timeout = floatval($request->getAttribute('timeout',$this->timeout));
		$fresh = true;
		for($try = 0;true;$try++){
			$deadline = $timeout > 0 ? new TimeoutCancellation($timeout) : null;
			$head = (is_null($deadline) or is_null($cancellation)) ? ($deadline ?? $cancellation) : new CompositeCancellation($cancellation,$deadline);
			$reused = false;
			try {
				$response = $this->exchange($request,$head,$cancellation,$reused);
				if($try >= $retries or in_array($response->getStatus(),array(429,502,503,504),true) === false or $request->isIdempotent() === false or $request->getBody()->isReplayable() === false){
					return $response;
				}
				$after = strval($response->getHeaders()->first('retry-after'));
				$wait = ctype_digit($after) ? floatval($after) : ($after === strval(null) ? null : max(0,intval(strtotime($after)) - time()));
				$wait = min(30,$wait ?? $this->retryDelay * (2 ** $try));
				$response->getBody()->discard(1 << 16,$cancellation);
				$error = new HttpError('The server answered with the status '.$response->getStatus(),$response->getStatus(),null,true,$response);
			} catch(\Throwable $error){
				if($error instanceof TimeoutError and $deadline?->isRequested() and $cancellation?->isRequested() !== true){
					throw new TimeoutError('The request to '.$request->getUri()->getOrigin().' timed out after '.$timeout.' seconds',0,$error);
				}
				$safe = ($error instanceof ConnectError or ($error instanceof HttpError and $error->retryable));
				$transient = ($safe or $error instanceof ClosedError);
				$replayable = $request->getBody()->isReplayable();
				if($cancellation?->isRequested() or $error instanceof CancelledError or $transient === false or $replayable === false){
					throw $error;
				} else if($safe and $reused and $fresh){
					$fresh = false;
					$try--;
					$wait = 0;
				} else if($try < $retries and ($safe or $request->isIdempotent())){
					$wait = min(30,$this->retryDelay * (2 ** $try));
				} else {
					throw $error;
				}
			}
			$this->stats['retries']++;
			$this->emit('retry',$request,$error,$try + 1);
			$wait > 0 and delay($wait,$cancellation);
			if($request->getBody()->rewind() === false){
				throw $error;
			}
		}
	}
	private function open(string $key,? Cancellation $cancellation = null) : Connection {
		list($mode,$scheme,$host,$port) = explode(chr(32),$key);
		$tls = null;
		if($scheme === 'https'){
			$tls = clone ($this->tls ?? new TlsContext);
			if(empty($tls->alpn) and $mode !== 'forward'){
				$tls->alpn = match(true){
					$mode === 'plain' , $this->http2 === false => array('http/1.1'),
					default => array('h2','http/1.1')
				};
			}
		}
		$connector = $mode === 'forward' ? $this->direct : $this->connector;
		$socket = $connector->connect($host,intval($port),$tls,$cancellation,$this->connectTimeout);
		$connection = new Connection($socket,$this->readTimeout);
		$protocol = $socket->getAlpnProtocol() ?? (($this->http2 === 'prior' and $scheme === 'http' and $mode === 'origin') ? 'h2' : 'http/1.1');
		$this->meta[$connection] = (object) array('protocol'=>$protocol,'uses'=>0,'session'=>null);
		return $connection;
	}
	private function session(string $key,bool $busy = false) : ? Http2 {
		$fallback = null;
		foreach($this->sessions[$key] ?? array() as $index => $session){
			if($session->isAvailable() === false){
				unset($this->sessions[$key][$index]);
			} else if($session->hasCapacity()){
				return $session;
			} else if(is_null($fallback) or $session->getStreamCount() < $fallback->getStreamCount()){
				$fallback = $session;
			}
		}
		return $busy ? $fallback : null;
	}
	private function forget(string $key,Http2 $session,Connection $connection) : void {
		$this->sessions[$key] = array_filter($this->sessions[$key] ?? array(),static fn(Http2 $other) : bool => $other !== $session);
		if(empty($this->sessions[$key])){
			unset($this->sessions[$key]);
		}
		$this->pool->discard($key,$connection);
	}
	private function exchange(Request $request,? Cancellation $head,? Cancellation $streaming,bool & $reused = false) : Response {
		$uri = $request->getUri();
		$forward = (is_null($this->forward) === false and $uri->isSecure() === false and $request->getAttribute('protocol') !== 'http/1.1');
		$key = $forward ? implode(chr(32),array('forward',$this->forward->scheme,$this->forward->host,$this->forward->port)) : implode(chr(32),array($request->getAttribute('protocol') === 'http/1.1' ? 'plain' : 'origin',$uri->scheme,trim($uri->host,'[]'),$uri->getPort()));
		$started = microtime(true);
		$session = $this->session($key);
		$connection = null;
		if(is_null($session)){
			$discover = ($forward === false and $this->http2 !== false and isset($this->protocols[$key]) === false and str_starts_with($key,'origin'));
			$multiplexed = ($this->protocols[$key] ?? null) === 'h2';
			$lock = ($discover or $multiplexed) ? ($this->locks[$key] ??= new Mutex)->acquire(-1,$head) : null;
			try {
				$session = is_null($lock) ? null : $this->session($key,$this->pool->getSize($key) >= $this->maxConnections);
				if(is_null($session)){
					$connection = $this->pool->acquire($key,-1,$head);
					$meta = $this->meta[$connection];
					$this->protocols[$key] = $meta->protocol;
					if($meta->protocol === 'h2'){
						$session = new Http2($connection,false,null,$this->maxStreams,$this->window,$this->maxHeaderSize,0,$this->readTimeout);
						$reference = \WeakReference::create($this);
						$session->onClose = static fn(Http2 $closed) : mixed => $reference->get()?->forget($key,$closed,$connection);
						$this->sessions[$key] []= $session->start();
					}
				}
			} finally {
				$lock?->release();
				if(isset($this->locks[$key]) and $this->locks[$key]->isLocked() === false and $this->locks[$key]->getWaitingCount() === 0){
					unset($this->locks[$key]);
				}
			}
		}
		if(is_null($session) === false){
			$reused = $session->getStats()['streams'] > 0;
			$response = $session->request($request,$head);
			$response->info = array('protocol'=>'h2','reused'=>$reused,'connected'=>microtime(true) - $started);
			return $this->decode($request,$response);
		}
		$meta = $this->meta[$connection];
		$reused = $meta->uses++ > 0;
		$target = $forward ? strval($uri->with(fragment : strval(null),user : strval(null),password : strval(null))) : $uri->getTarget();
		if($forward and is_null($this->forward->username) === false){
			$request->getHeaders()->default('proxy-authorization','Basic '.base64_encode($this->forward->username.chr(58).$this->forward->password));
		}
		$pool = $this->pool;
		try {
			$response = Http1::exchange($connection,$request,$target,$this->maxHeaderSize,$head,static fn(bool $reusable) : null => $pool->release($key,$connection,$reusable),$streaming);
		} catch(\Throwable $error){
			$pool->discard($key,$connection);
			throw $error;
		}
		$response->info = array('protocol'=>'http/'.$response->version,'reused'=>$reused,'connected'=>microtime(true) - $started);
		if($response->getStatus() === 101){
			$response->info['connection'] = $connection;
			$response->info['release'] = static fn() : null => $pool->discard($key,$connection);
		}
		return $this->decode($request,$response);
	}
	private function decode(Request $request,Response $response) : Response {
		$encoding = strtolower(strval($response->getHeaders()->get('content-encoding')));
		if($this->decompress === false or $request->getMethod() === 'HEAD' or in_array($encoding,array('gzip','x-gzip','deflate'),true) === false or function_exists('inflate_init') === false or $response->getBody()->isEmpty()){
			return $response;
		}
		$context = null;
		$body = $response->getBody()->pipe(static function(? string $chunk) use($encoding,& $context) : ? string {
			if(is_null($chunk)){
				if(is_null($context) === false and inflate_get_status($context) !== ZLIB_STREAM_END){
					throw new HttpError('The compressed body is truncated');
				}
				return null;
			} else if($chunk === strval(null)){
				return $chunk;
			}
			if(is_null($context)){
				$zlib = (strlen($chunk) > 1 and (ord($chunk[0]) & 0x0f) === 8 and ((ord($chunk[0]) << 8) | ord($chunk[1])) % 31 === 0);
				$context = inflate_init($encoding === 'deflate' ? ($zlib ? ZLIB_ENCODING_DEFLATE : ZLIB_ENCODING_RAW) : ZLIB_ENCODING_GZIP);
			}
			$output = @inflate_add($context,$chunk);
			if($output === false){
				throw new HttpError('The compressed body is corrupted');
			}
			return $output;
		});
		$response->info['encoding'] = $encoding;
		$response->getHeaders()->remove('content-encoding','content-length');
		return $response->setBody($body);
	}
	public function websocket(Uri | string $uri,array $protocols = array(),Headers | iterable $headers = array(),? Cancellation $cancellation = null,? float $timeout = null,int $maxMessageSize = 1 << 24) : WebSocket {
		$uri = Uri::parse($uri);
		$uri = $uri->with(scheme : array('ws'=>'http','wss'=>'https')[$uri->scheme] ?? $uri->scheme);
		$key = base64_encode(random_bytes(16));
		$headers = Headers::from($headers)->set('connection','Upgrade')->set('upgrade','websocket')->set('sec-websocket-version','13')->set('sec-websocket-key',$key);
		empty($protocols) || $headers->set('sec-websocket-protocol',implode(', ',$protocols));
		$response = $this->request('GET',$uri,$headers,cancellation : $cancellation,timeout : $timeout,redirects : 0,retries : 0,attributes : array('protocol'=>'http/1.1'));
		$connection = $response->info['connection'] ?? null;
		if($response->getStatus() !== 101 or is_null($connection) or strtolower(strval($response->getHeader('upgrade'))) !== 'websocket' or $response->getHeader('sec-websocket-accept') !== WebSocket::accept($key)){
			isset($response->info['release']) and call_user_func($response->info['release']);
			$response->getBody()->close();
			throw new HttpError('The server did not accept the WebSocket handshake , status '.$response->getStatus(),$response->getStatus(),null,false,$response);
		}
		$chosen = $response->getHeader('sec-websocket-protocol');
		if(is_null($chosen) === false and in_array($chosen,$protocols,true) === false){
			call_user_func($response->info['release']);
			throw new HttpError('The server selected a WebSocket protocol that was not offered');
		}
		$connection->timeout = -1;
		return new WebSocket($connection,true,$chosen,$maxMessageSize,$response->info['release']);
	}
	public function getCookieJar() : ? CookieJar {
		return $this->jar;
	}
	public function getConnector() : Connector {
		return $this->connector;
	}
	public function getStats() : array {
		$sessions = array_merge(...array_values($this->sessions));
		return $this->stats + array('pool'=>$this->pool->getStats(),'sessions'=>count($sessions),'streams'=>array_sum(array_map(static fn(Http2 $session) : int => $session->getStreamCount(),$sessions)));
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function close() : void {
		if($this->closed === false){
			$this->closed = true;
			foreach($this->sessions as $sessions){
				foreach($sessions as $session){
					$session->shutdown();
				}
			}
			$this->sessions = array();
			$this->pool->close();
		}
	}
	public function __destruct(){
		$this->close();
	}
}

?>