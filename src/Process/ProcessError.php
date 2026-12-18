<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Process;

class ProcessError extends \RuntimeException {
	public function __construct(string $message,int $code = 0,? \Throwable $previous = null,public readonly ? Result $result = null){
		parent::__construct($message,$code,$previous);
	}
}

?>