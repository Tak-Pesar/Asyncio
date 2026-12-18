<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

abstract class Message {
	protected Headers $headers;
	protected Body $body;
	public string $version = '1.1';

	public function getHeaders() : Headers {
		return $this->headers;
	}
	public function getHeader(string $name,? string $default = null) : ? string {
		return $this->headers->get($name,$default);
	}
	public function hasHeader(string $name) : bool {
		return $this->headers->has($name);
	}
	public function setHeader(string $name,string | int | float | array $value) : static {
		$this->headers->set($name,$value);
		return $this;
	}
	public function addHeader(string $name,string | int | float $value) : static {
		$this->headers->add($name,$value);
		return $this;
	}
	public function removeHeader(string ...$names) : static {
		$this->headers->remove(...$names);
		return $this;
	}
	public function getBody() : Body {
		return $this->body;
	}
	public function setBody(mixed $body) : static {
		$this->body = Body::from($body);
		return $this;
	}
	public function getVersion() : string {
		return $this->version;
	}
	public function getContentType() : ? string {
		return Headers::parameters(strval($this->headers->first('content-type')))[0] ?? null;
	}
}

?>