<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Errors;

class CompositeError extends \RuntimeException {
	public function __construct(public readonly array $errors,? string $message = null){
		$first = current($errors);
		parent::__construct($message ?? count($errors).' operations failed'.($first instanceof \Throwable ? ' , first : '.$first->getMessage() : strval(null)),0,$first instanceof \Throwable ? $first : null);
	}
	public function getErrors() : array {
		return $this->errors;
	}
}

?>