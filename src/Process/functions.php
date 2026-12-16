<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Process;

function start(array $command,mixed ...$options) : Process {
	return Process::start($command,...$options);
}

function run(array $command,mixed ...$options) : Result {
	return Process::run($command,...$options);
}

function shell(string $line,mixed ...$options) : Process {
	return Process::shell($line,...$options);
}

function pool(? WorkerPool $pool = null) : WorkerPool {
	static $default = null;
	if(is_null($pool) === false){
		$default = $pool;
	}
	if(is_null($default) or $default->isClosed()){
		$default = new WorkerPool(idleTimeout : 10);
	}
	return $default;
}

function offload(callable | string | array | object $task,mixed ...$arguments) : mixed {
	return pool()->run($task,$arguments);
}

?>