<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Process;

class WorkerError extends ProcessError {
	public function __construct(string $message,int $code = 0,? \Throwable $previous = null,public readonly ? string $class = null,public readonly ? string $origin = null,public readonly ? string $remoteTrace = null){
		parent::__construct($message,$code,$previous);
	}
	public function getOriginalClass() : ? string {
		return $this->class;
	}
	public function getOrigin() : ? string {
		return $this->origin;
	}
	public function getRemoteTrace() : ? string {
		return $this->remoteTrace;
	}
}

?>