<?php

declare(strict_types = 1);

namespace Tak\Asyncio;

use Swoole\Coroutine;

final class TaskState {
	static public int $alive = 0;
	static private int $counter = 0;
	static private ? \WeakMap $fibers = null;

	public readonly int $id;
	public readonly float $created;
	public string $status = 'pending';
	public ? \Closure $release = null;

	public function __construct(public readonly DeferredCancellation $cancellation,public readonly ? string $name = null,public readonly ? Task $parent = null){
		$this->id = ++self::$counter;
		$this->created = microtime(true);
	}
	static public function current() : ? Task {
		if(self::$alive === 0){
			return null;
		} else if(Loop::name() === 'Swoole'){
			$context = Coroutine::getContext();
			return is_null($context) ? null : ($context['asyncio.task'] ?? null);
		} else {
			$fiber = \Fiber::getCurrent();
			return is_null($fiber) ? null : (self::$fibers[$fiber] ?? null);
		}
	}
	static public function enter(Task $task) : void {
		if(Loop::name() === 'Swoole'){
			Coroutine::getContext()['asyncio.task'] = $task;
		} else {
			self::$fibers ??= new \WeakMap;
			self::$fibers[\Fiber::getCurrent()] = $task;
		}
	}
	static public function leave() : void {
		if(Loop::name() === 'Swoole'){
			unset(Coroutine::getContext()['asyncio.task']);
		} else {
			unset(self::$fibers[\Fiber::getCurrent()]);
		}
	}
	static public function cancellation(? Cancellation $given = null) : ? Cancellation {
		if(self::$alive === 0){
			return $given;
		}
		$ambient = self::current()?->getCancellation();
		if(is_null($ambient)){
			return $given;
		} else if(is_null($given) or $given === $ambient){
			return $ambient;
		} else {
			return new CompositeCancellation($given,$ambient);
		}
	}
}

?>