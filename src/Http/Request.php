<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

use Tak\Asyncio\Cancellation;

final class Request {
	private Uri $uri;
	private Headers $headers;
	private Body $body;
	private string $method;
	private ? array $form = null;
	public string $version = '1.1';
	public array $attributes = array();
	public array $parameters = array();
	public array $client = array();
	public ? array $tls = null;
	public ? Cancellation $cancellation = null;
	public int $limit = 0;

	public function __construct(string $method,Uri | string $uri,Headers | iterable $headers = array(),mixed $body = null){
		$this->setMethod($method);
		$this->uri = Uri::parse($uri);
		$this->headers = Headers::from($headers);
		$this->body = Body::from($body);
	}
	public function getMethod() : string {
		return $this->method;
	}
	public function setMethod(string $method) : self {
		if(preg_match('/^[!#$%&\'*+\-.^_`|~0-9a-zA-Z]+$/',$method) !== 1){
			throw new \InvalidArgumentException('Invalid HTTP method');
		}
		$this->method = in_array(strtoupper($method),array('GET','HEAD','POST','PUT','DELETE','PATCH','OPTIONS','TRACE','CONNECT'),true) ? strtoupper($method) : $method;
		return $this;
	}
	public function getUri() : Uri {
		return $this->uri;
	}
	public function setUri(Uri | string $uri) : self {
		$this->uri = Uri::parse($uri);
		return $this;
	}
	public function getPath() : string {
		return rawurldecode($this->uri->path);
	}
	public function getQuery(? string $name = null,mixed $default = null) : mixed {
		$query = $this->uri->getQuery();
		return is_null($name) ? $query : ($query[$name] ?? $default);
	}
	public function getHeaders() : Headers {
		return $this->headers;
	}
	public function getHeader(string $name,? string $default = null) : ? string {
		return $this->headers->get($name,$default);
	}
	public function hasHeader(string $name) : bool {
		return $this->headers->has($name);
	}
	public function setHeader(string $name,string | int | float | array $value) : self {
		$this->headers->set($name,$value);
		return $this;
	}
	public function addHeader(string $name,string | int | float $value) : self {
		$this->headers->add($name,$value);
		return $this;
	}
	public function removeHeader(string ...$names) : self {
		$this->headers->remove(...$names);
		return $this;
	}
	public function getBody() : Body {
		return $this->body;
	}
	public function setBody(mixed $body) : self {
		$this->body = Body::from($body);
		$this->form = null;
		return $this;
	}
	public function getVersion() : string {
		return $this->version;
	}
	public function getContentType() : ? string {
		return Headers::parameters(strval($this->headers->first('content-type')))[0] ?? null;
	}
	public function getCookies() : array {
		return Cookie::parseHeader(strval($this->headers->get('cookie')));
	}
	public function getCookie(string $name,? string $default = null) : ? string {
		return $this->getCookies()[$name] ?? $default;
	}
	public function text(? int $limit = null) : string {
		return $this->body->buffer($limit ?? $this->limit,$this->cancellation);
	}
	public function json(bool $associative = true,? int $limit = null) : mixed {
		return $this->body->json($associative,$limit ?? $this->limit,$this->cancellation);
	}
	public function form(? int $limit = null,int $maxFileSize = 0,? string $directory = null) : array {
		if(is_null($this->form)){
			$type = Headers::parameters(strval($this->headers->first('content-type')));
			if(($type[0] ?? null) === 'multipart/form-data'){
				if(empty($type['boundary'])){
					throw new HttpError('The multipart body has no boundary',400);
				}
				$this->form = Multipart::parse($this->body,$type['boundary'],maxSize : $limit ?? $this->limit,maxFileSize : $maxFileSize,directory : $directory,cancellation : $this->cancellation);
			} else if(($type[0] ?? null) === 'application/x-www-form-urlencoded'){
				$this->form = array(Uri::parseQuery($this->text($limit)),array());
			} else {
				$this->form = array(array(),array());
			}
		}
		return $this->form[0];
	}
	public function files(? int $limit = null,int $maxFileSize = 0,? string $directory = null) : array {
		$this->form($limit,$maxFileSize,$directory);
		return $this->form[1];
	}
	public function input(string $name,mixed $default = null) : mixed {
		return $this->form()[$name] ?? $this->getQuery($name,$default);
	}
	public function getParam(string $name,? string $default = null) : ? string {
		return $this->parameters[$name] ?? $default;
	}
	public function getAttribute(string $name,mixed $default = null) : mixed {
		return $this->attributes[$name] ?? $default;
	}
	public function setAttribute(string $name,mixed $value) : self {
		$this->attributes[$name] = $value;
		return $this;
	}
	public function getClient() : array {
		return $this->client;
	}
	public function getCancellation() : ? Cancellation {
		return $this->cancellation;
	}
	public function isSecure() : bool {
		return is_null($this->tls) === false or $this->uri->isSecure();
	}
	public function isIdempotent() : bool {
		return in_array($this->method,array('GET','HEAD','PUT','DELETE','OPTIONS','TRACE'),true);
	}
	public function accepts(string $type) : bool {
		$accept = strtolower(strval($this->headers->get('accept','*/*')));
		return str_contains($accept,strtolower($type)) or str_contains($accept,'*/*') or str_contains($accept,strstr(strtolower($type),'/',true).'/*');
	}
	public function __clone() : void {
		$this->headers = clone $this->headers;
	}
}

?>