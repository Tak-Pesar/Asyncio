<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Dns;

class DnsError extends \RuntimeException {
	public function __construct(string $message,public readonly int $rcode = 0,? \Throwable $previous = null){
		parent::__construct($message,$rcode,$previous);
	}
}

?>