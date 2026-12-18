<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\Errors;

final class QueryError extends DatabaseError {
	public function __construct(string $message,int $code = 0,public readonly ? string $state = null,public readonly ? string $query = null,public readonly array $details = array(),? \Throwable $previous = null){
		parent::__construct($message,$code,$previous);
	}
	public function getState() : ? string {
		return $this->state;
	}
	public function getQuery() : ? string {
		return $this->query;
	}
	public function getDetails() : array {
		return $this->details;
	}
}

?>