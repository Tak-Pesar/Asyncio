<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Dns;

use Tak\Asyncio\Cancellation;

function resolver(? Resolver $resolver = null) : Resolver {
	static $default = null;
	if(is_null($resolver) === false){
		$default = $resolver;
	}
	return $default ??= new Resolver;
}

function resolve(string $host,? int $family = null,? Cancellation $cancellation = null) : array {
	return resolver()->resolve($host,$family,$cancellation);
}

function query(string $name,int | string $type = Record::A,? Cancellation $cancellation = null) : array {
	return resolver()->query($name,$type,$cancellation);
}

function reverse(string $address,? Cancellation $cancellation = null) : array {
	return resolver()->reverse($address,$cancellation);
}

?>