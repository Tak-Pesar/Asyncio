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

final class SwooleDriver implements Driver {
	private static array $registry = array();
	private static array $events = array();
	private static array $watchers = array();
	private static array $signals = array();
	private static int $sequence = 0;

	public function __construct(){
		Event::cycle(self::sweep(...));
		Coroutine::set([
			'log_level'=>SWOOLE_LOG_TRACE,
			'hook_flags'=>SWOOLE_HOOK_ALL & ~ SWOOLE_HOOK_SOCKETS,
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
		Runtime::enableCoroutine(SWOOLE_HOOK_ALL & ~ SWOOLE_HOOK_SOCKETS);
	}
	public static function sleep(float $seconds) : void {
		Coroutine::sleep(max($seconds,0.001));
	}
	public static function delay(float $seconds,callable $callback) : string {
		$id = Timer::after(max(1,intval($seconds * 1000)),function() use($callback,&$id) : void {
			try {
				call_user_func($callback,strval($id));
			} finally {
				unset(self::$registry[$id]);
			}
		});
		self::$registry[$id] = true;
		return strval($id);
	}
	public static function repeat(float $seconds,callable $callback) : string {
		$id = Timer::tick(max(1,intval($seconds * 1000)),fn(int $timer_id) => call_user_func($callback,strval($timer_id)));
		self::$registry[$id] = true;
		return strval($id);
	}
	public static function queue(callable $callback,mixed ...$args) : void {
		$id = 'queue_'.strval(++self::$sequence);
		self::$registry[$id] = true;
		Coroutine::create(function() use($callback,$args,$id) : void {
			try {
				call_user_func_array($callback,$args);
			} finally {
				unset(self::$registry[$id]);
			}
		});
	}
	public static function defer(callable $callback) : string {
		$id = 'defer_'.strval(++self::$sequence);
		Event::defer(function() use($id,$callback) : void {
			if(array_key_exists($id,self::$registry)){
				call_user_func($callback);
			}
			unset(self::$registry[$id]);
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
		$key = is_object($resource) ? 'o'.spl_object_id($resource) : 'r'.intval(is_resource($resource) ? get_resource_id($resource) : $resource);
		$exists = array_key_exists($key,self::$watchers);
		self::$watchers[$key] ??= array('resource'=>$resource,'read'=>array(),'write'=>array());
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
			if($exists){
				@Event::del($watcher['resource']);
			}
		} else if($exists){
			@Event::set($watcher['resource'],null,null,$flags);
		} else {
			$added = @Event::add($watcher['resource'],static fn() : null => self::dispatch($key,'read'),static fn() : null => self::dispatch($key,'write'),$flags);
			if($added === false){
				$ids = array_merge(array_keys($watcher['read']),array_keys($watcher['write']));
				unset(self::$watchers[$key]);
				foreach($ids as $id){
					unset(self::$registry[$id],self::$events[$id]);
				}
				throw new \RuntimeException('Could not watch the resource');
			}
		}
	}
	private static function dispatch(string $key,string $kind) : void {
		foreach(self::$watchers[$key][$kind] ?? array() as $id => $callback){
			if(isset(self::$watchers[$key][$kind][$id])){
				$callback($id,self::$watchers[$key]['resource']);
			}
		}
	}
	public static function onSignal(int $signal,callable $callback) : string {
		$id = 'signal_'.strval(++self::$sequence);
		self::$signals[$signal][$id] = $callback;
		self::$registry[$id] = true;
		self::$events[$id] = array($signal,'signal');
		if(count(self::$signals[$signal]) === 1){
			Process::signal($signal,static function(int $signal) : void {
				foreach(self::$signals[$signal] ?? array() as $id => $callback){
					$callback($id,$signal);
				}
			});
		}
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
		} else if(ctype_digit($id) and Coroutine::exists(intval($id))){
			Coroutine::cancel(intval($id));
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
			private mixed $value;

			public function __construct(private int $cid){
			}
			public function suspend() : mixed {
				unset($this->throwBack);
				Coroutine::suspend();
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
					Coroutine::resume($this->cid);
				}
			}
			public function throw(\Throwable $throwable) : void {
				if(isset($this->throwBack) === false){
					$this->value = $throwable;
					$this->throwBack = true;
					Coroutine::resume($this->cid);
				}
			}
		};
	}
	public static function setErrorHandler(callable $callback) : void {
		@set_exception_handler($callback);
	}
	public static function run() : void {
		self::sweep();
		Event::wait();
	}
	public static function sweep() : void {
		if(in_array(true,self::$registry,true) === false){
			array_map(self::cancel(...),array_keys(self::$registry));
			Event::exit();
		}
	}
}

?>