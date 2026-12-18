<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

use Tak\Asyncio\Task;

use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\DeferredCancellation;

use Tak\Asyncio\Sync\Event;

use Tak\Asyncio\Sync\Semaphore;

use Tak\Asyncio\Socket\Connection;

use Tak\Asyncio\Socket\TlsContext;

use Tak\Asyncio\Socket\StreamSocket;

use Tak\Asyncio\Socket\Server as Listener;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

use function Tak\Asyncio\async;

use function Tak\Asyncio\spawn;

use function Tak\Asyncio\timeout;

final class Server {
	private \Closure $pipeline;
	private array $listeners = array();
	private array $hooks = array();
	private \SplObjectStorage $sessions;
	private \SplObjectStorage $idle;
	private ? Semaphore $limit;
	private Event $stopped;
	private bool $closing = false;
	private array $stats = array('connections'=>0,'requests'=>0,'active'=>0,'errors'=>0,'rejected'=>0,'bytesOut'=>0);

	public function __construct(callable $handler,array $middleware = array(),private readonly ? TlsContext $tls = null,private readonly bool $http2 = true,private readonly float $headerTimeout = 10,private readonly float $idleTimeout = 60,private readonly float $requestTimeout = 0,private readonly float $writeTimeout = 60,private readonly int $maxHeaderSize = 16384,private readonly int $maxBodySize = 1 << 24,private readonly int $maxConnections = 0,int $maxRequests = 0,private readonly int $maxRequestsPerConnection = 0,private readonly int $maxStreams = 100,private readonly ? \Closure $log = null,private readonly bool $exposeErrors = false,private readonly ? string $name = 'Asyncio'){
		$pipeline = $handler(...);
		foreach(array_reverse($middleware) as $layer){
			$pipeline = static fn(Request $request) : mixed => $layer($request,$pipeline);
		}
		$this->pipeline = $pipeline;
		$this->sessions = new \SplObjectStorage;
		$this->idle = new \SplObjectStorage;
		$this->limit = $maxRequests > 0 ? new Semaphore($maxRequests) : null;
		$this->stopped = new Event;
	}
	public static function normalize(mixed $result) : Response {
		return match(true){
			$result instanceof Response => $result,
			is_null($result) => Response::empty(204),
			is_string($result) => Response::html($result),
			is_int($result) => Response::empty($result),
			$result instanceof Body , $result instanceof \Traversable , $result instanceof \Closure , is_resource($result) => Response::stream($result),
			is_array($result) , is_object($result) , is_bool($result) , is_float($result) => Response::json($result),
			default => throw new \UnexpectedValueException('The handler returned an unsupported value of type '.get_debug_type($result))
		};
	}
	public function on(string $event,callable $callback) : self {
		if(in_array($event,array('request','response','error','connect','disconnect'),true) === false){
			throw new \InvalidArgumentException('Unknown server event '.$event);
		}
		$this->hooks[$event] []= $callback;
		return $this;
	}
	private function emit(string $event,mixed ...$arguments) : void {
		foreach($this->hooks[$event] ?? array() as $callback){
			try {
				$callback(...$arguments);
			} catch(\Throwable){
			}
		}
	}
	public function listen(string $address = '127.0.0.1',int $port = 8080,? TlsContext $tls = null,int $backlog = 511,bool $reusePort = false) : self {
		$tls ??= $this->tls;
		if(is_null($tls) === false and empty($tls->alpn)){
			$tls = $tls->withAlpn(...($this->http2 ? array('h2','http/1.1') : array('http/1.1')));
		}
		$listener = Listener::listen($address,$port,$tls,$backlog,$this->maxConnections,$reusePort,$this->headerTimeout);
		$listener->start($this->connection(...));
		$this->listeners []= $listener;
		return $this;
	}
	public function listenUnix(string $path,? TlsContext $tls = null,int $backlog = 511) : self {
		$listener = Listener::unix($path,$tls ?? $this->tls,$backlog,$this->maxConnections,$this->headerTimeout);
		$listener->start($this->connection(...));
		$this->listeners []= $listener;
		return $this;
	}
	public function wait() : void {
		$this->stopped->wait();
	}
	public function getPort(int $index = 0) : int {
		return $this->listeners[$index]->getPort();
	}
	public function getListeners() : array {
		return $this->listeners;
	}
	public function getStats() : array {
		return $this->stats + array('sessions'=>count($this->sessions),'idle'=>count($this->idle),'listeners'=>array_map(static fn(Listener $listener) : array => $listener->getStats(),$this->listeners));
	}
	public function isClosed() : bool {
		return $this->closing;
	}
	public function close(float $grace = 5) : void {
		if($this->closing){
			return;
		}
		$this->closing = true;
		foreach(iterator_to_array($this->idle,false) as $connection){
			$connection->close();
		}
		$pending = array();
		foreach(iterator_to_array($this->sessions,false) as $session){
			$pending []= async($session->shutdown(...),$grace);
		}
		foreach($this->listeners as $listener){
			$pending []= async($listener->close(...),$grace);
		}
		foreach($pending as $future){
			try {
				$future->await();
			} catch(\Throwable){
			}
		}
		$this->stopped->set();
	}
	private function connection(StreamSocket $client) : void {
		$this->stats['connections']++;
		$connection = new Connection($client,$this->writeTimeout);
		$peer = $client->getPeerName();
		$context = array('client'=>is_array($peer) ? array('address'=>$peer['address'] ?? $peer['host'] ?? strval(null),'port'=>intval($peer['port'] ?? 0)) : array('address'=>'unix','port'=>0),'tls'=>$client->getTlsInfo());
		$secure = $client->isEncrypted();
		$this->emit('connect',$context);
		try {
			$this->idle->attach($connection);
			try {
				$preface = ($client->getAlpnProtocol() === 'h2' or ($this->http2 and $secure === false and $connection->peek(3,$this->headerTimeout) === 'PRI' and $connection->peek(24,$this->headerTimeout) === Http2::PREFACE));
			} finally {
				$this->idle->detach($connection);
			}
			if($preface){
				$session = new Http2($connection,true,$this->dispatch(...),$this->maxStreams,1 << 20,$this->maxHeaderSize,$this->maxBodySize,$this->writeTimeout,$this->idleTimeout,$context);
				$this->sessions->attach($session);
				try {
					$this->closing ? $session->shutdown() : $session->run();
				} finally {
					$this->sessions->detach($session);
				}
			} else {
				$this->serve($connection,$secure,$context);
			}
		} catch(\Throwable){
		} finally {
			$connection->close();
			$this->emit('disconnect',$context);
		}
	}
	private function serve(Connection $connection,bool $secure,array $context) : void {
		for($count = 1;$this->closing === false;$count++){
			$this->idle->attach($connection);
			try {
				if($connection->peek(1,$count === 1 ? $this->headerTimeout : $this->idleTimeout) === strval(null)){
					return;
				}
			} catch(TimeoutError){
				return;
			} finally {
				$this->idle->detach($connection);
			}
			try {
				$request = Http1::request($connection,$this->maxHeaderSize,$secure,null,new TimeoutCancellation($this->headerTimeout),$this->maxBodySize);
			} catch(HttpError | TimeoutError $error){
				$status = $error instanceof TimeoutError ? 408 : ($error->getStatus() >= 400 ? $error->getStatus() : 400);
				$this->stats['errors']++;
				try {
					Http1::respond($connection,new Request('GET','/'),$this->finalize(Response::text($this->exposeErrors ? $error->getMessage() : Response::REASONS[$status],$status)),false);
					$connection->linger();
				} catch(\Throwable){
				}
				return;
			}
			if(is_null($request)){
				return;
			}
			$request->client = $context['client'];
			$request->tls = $context['tls'];
			$keep = ($this->closing === false and ($this->maxRequestsPerConnection === 0 or $count < $this->maxRequestsPerConnection) and ($request->version === '1.1' ? $request->getHeaders()->contains('connection','close') === false : $request->getHeaders()->contains('connection','keep-alive')));
			$expecting = ($request->getHeaders()->contains('expect','100-continue') and $request->getBody()->isEmpty() === false);
			if($expecting){
				$inner = $request->getBody();
				$request->setBody(Body::stream(static function(mixed $cancellation = null) use($connection,$inner,& $expecting) : ? string {
					if($expecting){
						$expecting = false;
						$connection->write("HTTP/1.1 100 Continue\r\n\r\n");
					}
					return $inner->read($cancellation);
				},$inner->getLength(),static fn() : null => $inner->close()));
			}
			$watch = null;
			$task = spawn($this->dispatch(...),$request);
			if($request->getBody()->isEmpty()){
				$watch = new DeferredCancellation;
				async(static function() use($connection,$watch,$task) : void {
					try {
						if($connection->peek(1,-1,$watch) === strval(null)){
							$task->cancel(new CancelledError('The client disconnected'));
						}
					} catch(\Throwable){
					}
				});
			}
			try {
				$response = $task->await();
			} catch(\Throwable $error){
				return;
			} finally {
				$watch?->cancel();
			}
			if($expecting){
				$keep = false;
			}
			if($response->getStatus() === 101 and is_null($response->upgrade) === false){
				Http1::respond($connection,$request,$response,false);
				call_user_func($response->upgrade,$connection);
				return;
			}
			$started = $request->getAttribute('started',hrtime(true));
			try {
				$keep = Http1::respond($connection,$request,$response,$keep and $response->getHeaders()->contains('connection','close') === false,null,$sent);
			} catch(\Throwable $error){
				$this->record($request,$response,0,$started,$error);
				return;
			}
			$this->record($request,$response,intval($sent),$started);
			if($keep === false or $request->getBody()->discard(1 << 20) === false){
				$connection->linger();
				return;
			}
		}
	}
	private function finalize(Response $response) : Response {
		is_null($this->name) || $response->getHeaders()->default('server',$this->name);
		return $response;
	}
	private function record(Request $request,Response $response,int $bytes,int $started,? \Throwable $error = null) : void {
		$this->stats['bytesOut'] += $bytes;
		if(is_null($this->log) === false){
			try {
				call_user_func($this->log,array('time'=>time(),'client'=>$request->client['address'] ?? strval(null),'method'=>$request->getMethod(),'target'=>$request->getUri()->getTarget(),'protocol'=>'HTTP/'.$request->version,'status'=>$response->getStatus(),'bytes'=>$bytes,'duration'=>(hrtime(true) - $started) / 1e9,'agent'=>$request->getHeader('user-agent'),'referer'=>$request->getHeader('referer'),'error'=>$error?->getMessage()));
			} catch(\Throwable){
			}
		}
	}
	public static function format(array $entry) : string {
		return sprintf('%s - - [%s] "%s %s %s" %d %d "%s" "%s" %.3f',$entry['client'] === strval(null) ? chr(45) : $entry['client'],date('d/M/Y:H:i:s O',$entry['time']),$entry['method'],$entry['target'],$entry['protocol'],$entry['status'],$entry['bytes'],$entry['referer'] ?? chr(45),$entry['agent'] ?? chr(45),$entry['duration']);
	}
	public function dispatch(Request $request) : Response {
		$this->stats['requests']++;
		$this->stats['active']++;
		$started = hrtime(true);
		$request->setAttribute('started',$started);
		$request->limit = $this->maxBodySize;
		$request->cancellation ??= Task::current()?->getCancellation();
		$lock = null;
		try {
			if(is_null($this->limit) === false and is_null($lock = $this->limit->tryAcquire())){
				$this->stats['rejected']++;
				$response = Response::text('The server is busy',503,array('retry-after'=>'1'));
			} else {
				$this->emit('request',$request);
				$pipeline = $this->pipeline;
				$response = self::normalize($this->requestTimeout > 0 ? timeout(static fn() : mixed => $pipeline($request),$this->requestTimeout) : $pipeline($request));
			}
		} catch(HttpError $error){
			$status = ($error->getStatus() >= 400 and $error->getStatus() < 600) ? $error->getStatus() : 500;
			$response = Response::text(($status < 500 or $this->exposeErrors) ? $error->getMessage() : Response::REASONS[$status],$status);
			$status >= 500 and $this->failed($request,$error);
		} catch(TimeoutError $error){
			if($request->cancellation?->isRequested()){
				throw $error;
			}
			$response = Response::text('The request took too long',503);
			$this->failed($request,$error);
		} catch(CancelledError $error){
			throw $error;
		} catch(\Throwable $error){
			if($request->cancellation?->isRequested()){
				throw $error;
			}
			$response = Response::text($this->exposeErrors ? get_class($error).' : '.$error->getMessage() : 'Internal Server Error',500);
			$this->failed($request,$error);
		} finally {
			$lock?->release();
			$this->stats['active']--;
		}
		$this->emit('response',$request,$response);
		if($request->version === '2'){
			$this->record($request,$response,intval($response->getBody()->getLength()),$started);
		}
		return $this->finalize($response);
	}
	private function failed(Request $request,\Throwable $error) : void {
		$this->stats['errors']++;
		$this->emit('error',$request,$error);
	}
	public function __destruct(){
		foreach($this->listeners as $listener){
			$listener->close();
		}
	}
}

?>