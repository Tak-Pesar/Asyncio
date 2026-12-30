<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Drivers;

use Tak\Asyncio\Driver;

use Tak\Asyncio\Suspension;

use Swoole\Coroutine;

use Swoole\Timer;

use Swoole\Process;

use Swoole\Event;

use Swoole\Runtime;

use Swoole\ExitException;

final class SwooleDriver implements Driver {
	private const int LIMIT = 1 << 50;

	private static array $registry = array();
	private static array $events = array();
	private static array $watchers = array();
	private static array $signals = array();
	private static array $routines = array();
	private static array $waiters = array();
	private static ? \Closure $handler = null;
	private static ? array $exit = null;
	private static int $sequence = 0;

	public function __construct(){
		$hooks = SWOOLE_HOOK_ALL & ~ SWOOLE_HOOK_SOCKETS;
		if(extension_loaded('curl') === false){
			$hooks &= ~ (SWOOLE_HOOK_CURL | SWOOLE_HOOK_NATIVE_CURL);
		}
		interface_exists(Suspension::class);
		Event::cycle(self::sweep(...));
		Coroutine::set([
			'log_level'=>SWOOLE_LOG_TRACE,
			'hook_flags'=>$hooks,
			'exit_condition'=>static function(){
				$cids = Coroutine::list();
				foreach($cids as $cid){
					if(Coroutine::exists($cid)){
						Coroutine::cancel($cid);
					}
				}
				$timerIds = Timer::list();
				foreach($timerIds as $timerId){
					Timer::clear($timerId);
				}
				return boolval(Coroutine::stats()['coroutine_num'] === 0);
			},
			'enable_deadlock_check'=>false
		]);
		Runtime::enableCoroutine($hooks);
	}
	private static function milliseconds(float $seconds) : int {
		$milliseconds = $seconds * 1000;
		return $milliseconds >= 1 ? intval(min($milliseconds,self::LIMIT)) : 1;
	}
	private static function call(callable $callback,array $arguments = array()) : void {
		try {
			call_user_func_array($callback,$arguments);
		} catch(ExitException $exit){
			self::$exit ??= array($exit->getStatus());
			Event::exit();
		} catch(\Throwable $error){
			if(is_null(self::$handler)){
				throw $error;
			} else {
				call_user_func(self::$handler,$error);
			}
		}
	}
	public static function sleep(float $seconds) : void {
		Coroutine::sleep(self::milliseconds($seconds) / 1000);
	}
	public static function delay(float $seconds,callable $callback) : string {
		$id = Timer::after(self::milliseconds($seconds),function() use($callback,&$id) : void {
			try {
				self::call($callback,array(strval($id)));
			} finally {
				unset(self::$registry[$id]);
			}
		});
		self::$registry[$id] = true;
		return strval($id);
	}
	public static function repeat(float $seconds,callable $callback) : string {
		$id = Timer::tick(self::milliseconds($seconds),fn(int $timer_id) => self::call($callback,array(strval($timer_id))));
		self::$registry[$id] = true;
		return strval($id);
	}
	public static function queue(callable $callback,mixed ...$args) : void {
		$id = 'queue_'.strval(++self::$sequence);
		self::$registry[$id] = true;
		Coroutine::create(function() use($callback,$args,$id) : void {
			$cid = Coroutine::getCid();
			self::$routines[$cid] = $id;
			try {
				self::call($callback,$args);
			} finally {
				unset(self::$registry[$id],self::$routines[$cid]);
			}
		});
		self::leave();
	}
	public static function defer(callable $callback) : string {
		$id = 'defer_'.strval(++self::$sequence);
		Event::defer(function() use($id,$callback) : void {
			try {
				if(array_key_exists($id,self::$registry)){
					self::call($callback);
				}
			} finally {
				unset(self::$registry[$id]);
			}
		});
		self::$registry[$id] = true;
		return $id;
	}
	public static function onReadable(mixed $resource,callable $callback) : string {
		return self::watch($resource,$callback,'read');
	}
	public static function onWritable(mixed $resource,callable $callback) : string {
		return self::watch($resource,$callback,'write');
	}
	private static function watch(mixed $resource,callable $callback,string $kind) : string {
		$id = 'event_'.strval(++self::$sequence);
		$key = match(true){
			is_object($resource) => 'o'.spl_object_id($resource),
			is_resource($resource) => 'r'.get_resource_id($resource),
			default => 'f'.intval($resource)
		};
		$exists = array_key_exists($key,self::$watchers);
		self::$watchers[$key] ??= array('resource'=>$resource,'handle'=>null,'token'=>null,'read'=>array(),'write'=>array());
		self::$watchers[$key][$kind][$id] = $callback;
		self::$registry[$id] = true;
		self::$events[$id] = array($key,$kind);
		self::sync($key,$exists);
		return $id;
	}
	private static function sync(string $key,bool $exists) : void {
		$watcher = self::$watchers[$key];
		$flags = (empty($watcher['read']) ? 0 : SWOOLE_EVENT_READ) | (empty($watcher['write']) ? 0 : SWOOLE_EVENT_WRITE);
		if($flags === 0){
			unset(self::$watchers[$key]);
			self::release($watcher['handle']);
		} else if($exists){
			try {
				(is_null($watcher['handle']) or gettype($watcher['resource']) === 'resource (closed)') || @Event::set($watcher['handle'],null,null,$flags);
			} catch(\Throwable){
			}
		} else {
			$meta = is_resource($watcher['resource']) ? stream_get_meta_data($watcher['resource']) : array();
			$plain = str_starts_with(strtolower(strval($meta['stream_type'] ?? null)),'stdio');
			$handle = ($plain and $meta['seekable']) ? null : self::attach($key,$flags);
			if($handle === false){
				array_map(self::forget(...),array_keys(array_filter(self::$watchers,static fn(array $other) : bool => is_null($other['handle']) === false and gettype($other['resource']) === 'resource (closed)')));
				$handle = self::attach($key,$flags);
			}
			if(is_null($handle) === false and $handle !== false){
				self::$watchers[$key]['handle'] = $handle;
			} else if($plain and is_null($handle)){
				self::poll($key,self::$watchers[$key]['token'] = ++self::$sequence);
			} else {
				$ids = array_merge(array_keys($watcher['read']),array_keys($watcher['write']));
				unset(self::$watchers[$key]);
				foreach($ids as $id){
					unset(self::$registry[$id],self::$events[$id]);
				}
				throw new \RuntimeException('Could not watch the resource');
			}
		}
	}
	private static function attach(string $key,int $flags) : mixed {
		error_clear_last();
		try {
			$added = @Event::add(self::$watchers[$key]['resource'],static fn() : null => self::dispatch($key,'read'),static fn() : null => self::dispatch($key,'write'),$flags);
		} catch(\Throwable){
			return false;
		}
		return match(true){
			is_int($added) => $added,
			$added === false => str_contains(strval(error_get_last()['message'] ?? null),'swoole_event_add failed') ? null : false,
			default => self::$watchers[$key]['resource']
		};
	}
	private static function release(mixed $handle) : void {
		try {
			is_null($handle) || @Event::del($handle);
		} catch(\Throwable){
		}
	}
	private static function forget(string $key) : void {
		self::release(self::$watchers[$key]['handle']);
		self::$watchers[$key]['handle'] = null;
	}
	private static function poll(string $key,int $token) : void {
		Event::defer(static function() use($key,$token) : void {
			if((self::$watchers[$key]['token'] ?? null) === $token){
				self::dispatch($key,'read');
				self::dispatch($key,'write');
			}
			if((self::$watchers[$key]['token'] ?? null) === $token){
				self::poll($key,$token);
			}
		});
	}
	private static function dispatch(string $key,string $kind) : void {
		foreach(self::$watchers[$key][$kind] ?? array() as $id => $callback){
			if(isset(self::$watchers[$key][$kind][$id])){
				self::call($callback,array($id,self::$watchers[$key]['resource']));
			}
		}
	}
	public static function onSignal(int $signal,callable $callback) : string {
		$id = 'signal_'.strval(++self::$sequence);
		if(empty(self::$signals[$signal])){
			$handled = @Process::signal($signal,static function(int $signal) : void {
				foreach(self::$signals[$signal] ?? array() as $id => $callback){
					if(isset(self::$signals[$signal][$id])){
						self::call($callback,array($id,$signal));
					}
				}
			});
			if($handled === false){
				throw new \RuntimeException('Could not handle the signal '.$signal);
			}
		}
		self::$signals[$signal][$id] = $callback;
		self::$registry[$id] = true;
		self::$events[$id] = array($signal,'signal');
		return $id;
	}
	public static function cancel(string $id) : void {
		if(str_starts_with($id,'defer_') or str_starts_with($id,'queue_')){
			unset(self::$registry[$id]);
		} else if(str_starts_with($id,'event_')){
			if(array_key_exists($id,self::$events)){
				list($key,$kind) = self::$events[$id];
				unset(self::$registry[$id],self::$events[$id],self::$watchers[$key][$kind][$id]);
				if(array_key_exists($key,self::$watchers)){
					self::sync($key,true);
				}
			}
		} else if(str_starts_with($id,'signal_')){
			if(array_key_exists($id,self::$events)){
				$signal = self::$events[$id][0];
				unset(self::$registry[$id],self::$events[$id],self::$signals[$signal][$id]);
				if(empty(self::$signals[$signal])){
					unset(self::$signals[$signal]);
					@Process::signal($signal,null);
				}
			}
		} else if(ctype_digit($id) and Timer::exists(intval($id))){
			Timer::clear(intval($id));
			unset(self::$registry[intval($id)]);
		}
	}
	public static function reference(string $id) : string {
		if(array_key_exists($id,self::$registry)){
			self::$registry[$id] = true;
		}
		return $id;
	}
	public static function unreference(string $id) : string {
		if(array_key_exists($id,self::$registry)){
			self::$registry[$id] = false;
		}
		return $id;
	}
	public static function isReferenced(string $id) : bool {
		if(array_key_exists($id,self::$registry)){
			return boolval(self::$registry[$id]);
		} else {
			throw new \Error('Invalid callback identifier '.$id);
		}
	}
	public static function getSuspension() : Suspension {
		$cid = Coroutine::getCid();
		return new class($cid) implements Suspension {
			protected bool $throwBack;
			protected bool $waiting = false;
			protected bool $settled = false;
			private mixed $value;

			public function __construct(private int $cid){
			}
			public function suspend() : mixed {
				if($this->settled){
					unset($this->throwBack);
					$this->settled = false;
				}
				if(isset($this->throwBack) === false){
					$this->waiting = true;
					try {
						Coroutine::suspend();
					} finally {
						$this->waiting = false;
					}
				}
				$this->settled = true;
				if(isset($this->throwBack) === false){
					throw new \RuntimeException('Coroutine resumed without a value or exception');
				} else if($this->throwBack){
					throw $this->value;
				} else {
					return $this->value;
				}
			}
			public function resume(mixed $value = null) : void {
				if(isset($this->throwBack) === false){
					$this->value = $value;
					$this->throwBack = false;
					$this->waiting and Coroutine::resume($this->cid);
				}
			}
			public function throw(\Throwable $throwable) : void {
				if(isset($this->throwBack) === false){
					$this->value = $throwable;
					$this->throwBack = true;
					$this->waiting and Coroutine::resume($this->cid);
				}
			}
		};
	}
	public static function setErrorHandler(callable $callback) : void {
		self::$handler = $callback(...);
		@set_exception_handler($callback);
	}
	public static function run() : void {
		$cid = Coroutine::getCid();
		if($cid > 0){
			$id = self::$routines[$cid] ?? null;
			if(is_null($id) === false){
				self::$registry[$id] = false;
			}
			self::$waiters[$cid] = true;
			try {
				Coroutine::suspend();
			} finally {
				unset(self::$waiters[$cid]);
				if(is_null($id) === false and array_key_exists($id,self::$registry)){
					self::$registry[$id] = true;
				}
			}
		} else {
			self::leave();
			Event::cycle(self::sweep(...));
			self::sweep();
			Event::wait();
			if(is_null(self::$exit) === false){
				exit(current(self::$exit));
			}
		}
	}
	private static function leave() : void {
		if(is_null(self::$exit) === false and Coroutine::getCid() < 0){
			Event::defer(Event::exit(...));
			Event::wait();
			exit(current(self::$exit));
		}
	}
	public static function sweep() : void {
		if(in_array(true,self::$registry,true) === false){
			if(empty(self::$waiters)){
				array_map(self::cancel(...),array_keys(self::$registry));
				Event::exit();
			} else {
				foreach(array_keys(self::$waiters) as $cid){
					unset(self::$waiters[$cid]);
					Coroutine::exists($cid) and Coroutine::resume($cid);
				}
			}
		}
	}
}

?>