<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Sync\Mutex;

use Tak\Asyncio\Promise\DeferredFuture;

use Tak\Asyncio\Database\Redis\Push;

use Tak\Asyncio\Database\Redis\Subscription;

use Tak\Asyncio\Database\Errors\DatabaseError;

use Tak\Asyncio\Database\Errors\ConnectionError;

use Tak\Asyncio\Database\Errors\AuthenticationError;

use Tak\Asyncio\Database\Errors\ProtocolError;

use Tak\Asyncio\Database\Errors\QueryError;

use Tak\Asyncio\Database\Errors\CancelledError;

use SplQueue;

final class Redis implements Connection {
	private const array EVENTS = array(
		'message'=>'subscribe',
		'pmessage'=>'psubscribe',
		'smessage'=>'ssubscribe'
	);
	private const array CONFIRMATIONS = array('subscribe','psubscribe','ssubscribe','unsubscribe','punsubscribe','sunsubscribe');

	private Config $config;
	private Stream $stream;
	private Mutex $mutex;
	private SplQueue $pending;
	private bool $reading = false;
	private bool $closed = false;
	private int $protocol = 2;
	private int $confirmations = 0;
	private array $subscriptions = array();
	private array $waiting = array();
	private array $server = array();
	private ? \Closure $push = null;

	public function __construct(Config | string $config){
		$this->config = is_string($config) ? Config::parse($config) : $config;
		$this->stream = new Stream($this->config);
		$this->mutex = new Mutex;
		$this->pending = new SplQueue;
	}
	public function connect(? Cancellation $cancellation = null) : void {
		$this->closed = false;
		$this->ready();
	}
	public function execute(array $arguments,? Cancellation $cancellation = null) : mixed {
		$this->ready();
		$deferred = new DeferredFuture;
		$this->pending->enqueue(array($deferred,strtoupper(strval(reset($arguments)))));
		$this->transmit(self::encode($arguments));
		return $this->settle($deferred,$cancellation);
	}
	public function call(string $command,mixed ...$arguments) : mixed {
		return $this->execute(array($command,...$arguments));
	}
	public function __call(string $name,array $arguments) : mixed {
		return $this->execute(array($name,...$arguments));
	}
	public function pipeline(array $commands,? Cancellation $cancellation = null) : array {
		if(empty($commands)){
			return array();
		}
		$this->ready();
		$deferreds = array();
		$data = strval(null);
		foreach($commands as $key => $arguments){
			$arguments = is_array($arguments) ? $arguments : array($arguments);
			$deferreds[$key] = new DeferredFuture;
			$this->pending->enqueue(array($deferreds[$key],strtoupper(strval(reset($arguments)))));
			$data .= self::encode($arguments);
		}
		$this->transmit($data);
		$replies = array();
		foreach($deferreds as $key => $deferred){
			try {
				$replies[$key] = $this->settle($deferred,$cancellation);
			} catch(QueryError $error){
				$replies[$key] = $error;
			}
		}
		return $replies;
	}
	public function multi(array $commands,? Cancellation $cancellation = null) : array {
		$replies = $this->pipeline(array(array('MULTI'),...array_values($commands),array('EXEC')),$cancellation);
		$result = end($replies);
		if($result instanceof \Throwable){
			throw $result;
		}
		if(is_array($result) === false){
			$failed = array_filter($replies,static fn(mixed $reply) : bool => $reply instanceof \Throwable);
			throw new QueryError('The transaction was aborted'.(empty($failed) ? strval(null) : ' , '.reset($failed)->getMessage()));
		}
		return $result;
	}
	public function subscribe(string ...$channels) : Subscription {
		return $this->listen('subscribe',$channels);
	}
	public function psubscribe(string ...$patterns) : Subscription {
		return $this->listen('psubscribe',$patterns);
	}
	public function ssubscribe(string ...$channels) : Subscription {
		return $this->listen('ssubscribe',$channels);
	}
	public function onPush(? callable $callback) : void {
		$this->push = is_null($callback) ? null : $callback(...);
		if(is_null($this->push) === false and $this->stream->isClosed() === false){
			$this->wake();
		}
	}
	public function ping(? Cancellation $cancellation = null) : bool {
		try {
			$reply = $this->execute(array('PING'),$cancellation);
			return $reply === 'PONG' || (is_array($reply) and strtolower(strval(reset($reply))) === 'pong');
		} catch(DatabaseError){
			return false;
		}
	}
	public function getProtocol() : int {
		return $this->protocol;
	}
	public function getServer() : array {
		return $this->server;
	}
	public function isAlive() : bool {
		return $this->stream->isAlive();
	}
	public function isClosed() : bool {
		return $this->closed or $this->stream->isClosed();
	}
	public function isIdle() : bool {
		return $this->stream->isClosed() === false and $this->pending->isEmpty() and empty($this->subscriptions);
	}
	public function close() : void {
		$this->closed = true;
		$this->fail(new ConnectionError('The connection is closed'));
	}
	public function getConfig() : Config {
		return $this->config;
	}
	private function listen(string $kind,array $channels) : Subscription {
		if(empty($channels)){
			throw new \InvalidArgumentException('At least one channel is needed');
		}
		$this->ready();
		$subscription = new Subscription($kind,$channels,$this->unlisten(...),max(1,intval($this->config->option('subscription_buffer',1024))));
		$deferreds = array();
		foreach($channels as $channel){
			$key = $kind.chr(58).$channel;
			$this->subscriptions[$key][spl_object_id($subscription)] = $subscription;
			$deferreds []= $this->waiting[$key] []= new DeferredFuture;
			$this->confirmations++;
		}
		$this->transmit(self::encode(array(strtoupper($kind),...$channels)));
		foreach($deferreds as $deferred){
			$deferred->getFuture()->await();
		}
		return $subscription;
	}
	private function unlisten(Subscription $subscription) : void {
		$channels = array();
		foreach($subscription->channels as $channel){
			$key = $subscription->kind.chr(58).$channel;
			unset($this->subscriptions[$key][spl_object_id($subscription)]);
			if(empty($this->subscriptions[$key])){
				unset($this->subscriptions[$key]);
				$channels []= $channel;
			}
		}
		if($channels and $this->stream->isClosed() === false){
			$this->confirmations += count($channels);
			try {
				$this->transmit(self::encode(array(strtoupper(substr($subscription->kind,0,-9).'unsubscribe'),...$channels)));
			} catch(\Throwable){
			}
		}
	}
	private function ready() : void {
		if($this->reading or $this->stream->isAlive()){
			return;
		}
		$lock = $this->mutex->acquire();
		try {
			if($this->stream->isAlive() === false){
				if($this->closed){
					throw new ConnectionError('The connection is closed');
				}
				$this->establish();
			}
		} finally {
			$lock->release();
		}
	}
	private function establish() : void {
		$this->fail(new ConnectionError('The connection was lost'));
		$this->stream->connect();
		try {
			if(is_null($this->config->tls) === false){
				$this->stream->encrypt();
			}
			$config = $this->config;
			$name = $config->option('client_name');
			$this->protocol = 2;
			$this->server = array();
			if(intval($config->option('protocol',3)) >= 3){
				$hello = array('HELLO','3');
				if(is_null($config->password) === false){
					array_push($hello,'AUTH',is_null($config->username) || $config->username === strval(null) ? 'default' : $config->username,$config->password);
				}
				if(is_string($name)){
					array_push($hello,'SETNAME',$name);
				}
				try {
					$this->server = $this->handshake($hello);
					$this->protocol = 3;
				} catch(QueryError $error){
					if(preg_match('/WRONGPASS|invalid (username-)?password|NOAUTH|AUTH <password> called/i',$error->getMessage())){
						throw new AuthenticationError($error->getMessage(),0,$error);
					}
				}
			}
			if($this->protocol === 2){
				if(is_null($config->password) === false){
					$auth = is_null($config->username) || $config->username === strval(null) ? array('AUTH',$config->password) : array('AUTH',$config->username,$config->password);
					try {
						$this->handshake($auth);
					} catch(QueryError $error){
						throw new AuthenticationError($error->getMessage(),0,$error);
					}
				}
				if(is_string($name)){
					$this->handshake(array('CLIENT','SETNAME',$name));
				}
			}
			if(is_null($config->database) === false and $config->database !== strval(null) and $config->database !== '0'){
				$this->handshake(array('SELECT',$config->database));
			}
		} catch(\Throwable $error){
			$this->stream->close();
			throw $error;
		}
	}
	private function handshake(array $arguments) : mixed {
		$this->stream->write(self::encode($arguments));
		$reply = $this->read();
		if($reply instanceof \Throwable){
			throw $reply;
		}
		return $reply;
	}
	private function transmit(string $data) : void {
		$this->wake();
		try {
			$this->stream->send($data);
		} catch(\Throwable $error){
			$this->fail($error);
		}
	}
	private function wake() : void {
		if($this->reading === false){
			$this->reading = true;
			Loop::queue($this->reader(...));
		}
	}
	private function settle(DeferredFuture $deferred,? Cancellation $cancellation) : mixed {
		try {
			return $deferred->getFuture()->await($cancellation);
		} catch(DatabaseError $error){
			throw $error;
		} catch(\Throwable $error){
			throw new CancelledError('The operation was cancelled , '.$error->getMessage(),0,$error);
		}
	}
	private function reader() : void {
		try {
			while($this->pending->isEmpty() === false or $this->confirmations > 0 or empty($this->subscriptions) === false or is_null($this->push) === false){
				$reply = $this->read();
				if($reply instanceof Push){
					$this->dispatch($reply->data);
				} else if($this->protocol === 2 and is_array($reply) and (empty($this->subscriptions) === false or $this->confirmations > 0) and is_string($reply[0] ?? null) and (array_key_exists($reply[0],self::EVENTS) or in_array($reply[0],self::CONFIRMATIONS,true))){
					$this->dispatch($reply);
				} else if($this->pending->isEmpty()){
					throw new ProtocolError('Unexpected reply from the server');
				} else {
					list($deferred,$command) = $this->pending->dequeue();
					if($reply instanceof \Throwable){
						$deferred->error($reply);
					} else {
						$deferred->complete(($this->protocol === 2 and is_array($reply) and $command === 'HGETALL') ? self::pairs($reply) : $reply);
					}
				}
			}
			$this->reading = false;
		} catch(\Throwable $error){
			$this->reading = false;
			$this->fail($error instanceof DatabaseError ? $error : new ConnectionError($error->getMessage(),0,$error));
		}
	}
	private function dispatch(array $data) : void {
		$kind = strval($data[0] ?? null);
		if(array_key_exists($kind,self::EVENTS)){
			$pattern = $kind === 'pmessage' ? strval($data[1]) : null;
			$channel = strval($kind === 'pmessage' ? $data[2] : $data[1]);
			$message = array('channel'=>$channel,'payload'=>$kind === 'pmessage' ? $data[3] : $data[2],'pattern'=>$pattern);
			foreach($this->subscriptions[self::EVENTS[$kind].chr(58).($pattern ?? $channel)] ?? array() as $subscription){
				$subscription->deliver($message);
			}
		} else if(in_array($kind,self::CONFIRMATIONS,true)){
			$this->confirmations = max(0,$this->confirmations - 1);
			$key = $kind.chr(58).strval($data[1] ?? null);
			if(empty($this->waiting[$key]) === false){
				$deferred = array_shift($this->waiting[$key]);
				if(empty($this->waiting[$key])){
					unset($this->waiting[$key]);
				}
				$deferred->complete($data[2] ?? null);
			}
		} else if(is_null($this->push) === false){
			call_user_func($this->push,$data);
		}
	}
	private function fail(\Throwable $error) : void {
		$this->stream->close();
		$pending = $this->pending;
		$waiting = $this->waiting;
		$subscriptions = $this->subscriptions;
		$this->pending = new SplQueue;
		$this->waiting = array();
		$this->subscriptions = array();
		$this->confirmations = 0;
		foreach($pending as list($deferred)){
			$deferred->error($error);
		}
		foreach($waiting as $deferreds){
			foreach($deferreds as $deferred){
				$deferred->error($error);
			}
		}
		foreach($subscriptions as $group){
			foreach($group as $subscription){
				$subscription->stop();
			}
		}
	}
	private function read() : mixed {
		$line = $this->stream->line();
		if($line === strval(null)){
			throw new ProtocolError('Empty reply from the server');
		}
		$rest = substr($line,1);
		switch($line[0]){
			case '+':
				return $rest;
			case '-':
				return new QueryError($rest,0,strtok($rest,chr(32)) ?: null);
			case ':':
				return intval($rest);
			case '$':
			case '=':
			case '!':
				$length = intval($rest);
				if($length < 0){
					return null;
				}
				$data = substr($this->stream->read($length + 2),0,$length);
				if($line[0] === '='){
					return substr($data,4);
				} else if($line[0] === '!'){
					return new QueryError($data,0,strtok($data,chr(32)) ?: null);
				} else {
					return $data;
				}
			case '*':
			case '~':
			case '>':
				$count = intval($rest);
				if($count < 0){
					return null;
				}
				$items = array();
				for($i = 0;$i < $count;$i++){
					$items []= $this->read();
				}
				return $line[0] === '>' ? new Push($items) : $items;
			case '%':
				$count = intval($rest);
				$map = array();
				for($i = 0;$i < $count;$i++){
					$key = $this->read();
					$value = $this->read();
					if(is_string($key) or is_int($key)){
						$map[$key] = $value;
					} else {
						$map []= array($key,$value);
					}
				}
				return $map;
			case '|':
				$count = intval($rest);
				for($i = 0;$i < $count * 2;$i++){
					$this->read();
				}
				return $this->read();
			case '_':
				return null;
			case '#':
				return $rest === 't';
			case ',':
				return match($rest){
					'inf' => INF,
					'-inf' => - INF,
					'nan' => NAN,
					default => floatval($rest)
				};
			case '(':
				return strval(intval($rest)) === ltrim($rest,chr(43)) ? intval($rest) : $rest;
			default:
				throw new ProtocolError('Unknown reply type '.$line[0]);
		}
	}
	private static function pairs(array $reply) : array {
		$map = array();
		for($i = 0;$i + 1 < count($reply);$i += 2){
			$map[$reply[$i]] = $reply[$i + 1];
		}
		return $map;
	}
	private static function encode(array $arguments) : string {
		$flat = array();
		foreach($arguments as $argument){
			if(is_array($argument)){
				if(array_is_list($argument)){
					array_push($flat,...$argument);
				} else {
					foreach($argument as $key => $value){
						array_push($flat,$key,$value);
					}
				}
			} else {
				$flat []= $argument;
			}
		}
		$data = chr(42).count($flat).chr(13).chr(10);
		foreach($flat as $argument){
			if(is_bool($argument)){
				$argument = strval(intval($argument));
			} else if(is_float($argument)){
				$argument = is_infinite($argument) ? ($argument > 0 ? '+inf' : '-inf') : var_export($argument,true);
			} else {
				$argument = strval($argument);
			}
			$data .= chr(36).strlen($argument).chr(13).chr(10).$argument.chr(13).chr(10);
		}
		return $data;
	}
	public function __destruct(){
		$this->stream->close();
	}
}

?>