<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

final class CookieJar implements \Countable , \IteratorAggregate {
	private array $cookies = array();

	public function __construct(private readonly int $maxPerDomain = 50,private readonly int $maxTotal = 3000,private readonly ? \Closure $policy = null,private readonly bool $sessions = true){
	}
	public function store(Cookie $cookie) : bool {
		$key = $cookie->getKey();
		if($cookie->isExpired()){
			unset($this->cookies[$key]);
			return false;
		}
		if($this->sessions === false and $cookie->isSession()){
			return false;
		}
		if(array_key_exists($key,$this->cookies) === false){
			$domain = array_keys(array_filter($this->cookies,static fn(Cookie $stored) : bool => $stored->domain === $cookie->domain));
			if(count($domain) >= $this->maxPerDomain){
				unset($this->cookies[$domain[0]]);
			}
			if(count($this->cookies) >= $this->maxTotal){
				$this->purge();
				if(count($this->cookies) >= $this->maxTotal){
					unset($this->cookies[array_key_first($this->cookies)]);
				}
			}
		}
		unset($this->cookies[$key]);
		$this->cookies[$key] = $cookie;
		return true;
	}
	public function capture(Uri | string $uri,Response | Headers | iterable $source) : int {
		$uri = Uri::parse($uri);
		$headers = $source instanceof Response ? $source->getHeaders() : Headers::from($source);
		$stored = 0;
		foreach($headers->all('set-cookie') as $line){
			$cookie = Cookie::parse($line,$uri);
			if(is_null($cookie)){
				continue;
			}
			if(is_null($this->policy) === false and call_user_func($this->policy,$cookie,$uri) !== true){
				continue;
			}
			$stored += intval($this->store($cookie));
		}
		return $stored;
	}
	public function match(Uri | string $uri,bool $crossSite = false,bool $safe = true) : array {
		$uri = Uri::parse($uri);
		$now = time();
		$matched = array();
		foreach($this->cookies as $key => $cookie){
			if($cookie->isExpired($now)){
				unset($this->cookies[$key]);
			} else if($cookie->matches($uri)){
				if($crossSite and ($cookie->sameSite === 'Strict' or ($cookie->sameSite !== 'None' and $safe === false))){
					continue;
				}
				$matched []= $cookie;
			}
		}
		usort($matched,static fn(Cookie $a,Cookie $b) : int => array(strlen($b->path),$a->created) <=> array(strlen($a->path),$b->created));
		return $matched;
	}
	public function header(Uri | string $uri,bool $crossSite = false,bool $safe = true) : ? string {
		$pairs = array_map(static fn(Cookie $cookie) : string => $cookie->name.chr(61).$cookie->value,$this->match($uri,$crossSite,$safe));
		return empty($pairs) ? null : implode('; ',$pairs);
	}
	public function get(string $name,Uri | string | null $uri = null) : ? Cookie {
		foreach(is_null($uri) ? $this->cookies : $this->match($uri) as $cookie){
			if($cookie->name === $name and $cookie->isExpired() === false){
				return $cookie;
			}
		}
		return null;
	}
	public function remove(string $name,? string $domain = null,? string $path = null) : int {
		$removed = 0;
		foreach($this->cookies as $key => $cookie){
			if($cookie->name === $name and (is_null($domain) or $cookie->domain === strtolower($domain)) and (is_null($path) or $cookie->path === $path)){
				unset($this->cookies[$key]);
				$removed++;
			}
		}
		return $removed;
	}
	public function clear(? string $domain = null) : void {
		$this->cookies = is_null($domain) ? array() : array_filter($this->cookies,static fn(Cookie $cookie) : bool => $cookie->domain !== strtolower($domain));
	}
	public function purge() : int {
		$before = count($this->cookies);
		$now = time();
		$this->cookies = array_filter($this->cookies,static fn(Cookie $cookie) : bool => $cookie->isExpired($now) === false);
		return $before - count($this->cookies);
	}
	public function all() : array {
		$this->purge();
		return array_values($this->cookies);
	}
	public function toArray(bool $sessions = false) : array {
		return array_values(array_map(static fn(Cookie $cookie) : array => $cookie->toArray(),array_filter($this->all(),static fn(Cookie $cookie) : bool => $sessions or $cookie->isSession() === false)));
	}
	public function load(array $cookies) : self {
		foreach($cookies as $data){
			$this->store($data instanceof Cookie ? $data : Cookie::fromArray($data));
		}
		return $this;
	}
	public function save(string $path,bool $sessions = false) : void {
		if(file_put_contents($path,json_encode($this->toArray($sessions),JSON_THROW_ON_ERROR),LOCK_EX) === false){
			throw new \RuntimeException('Could not write the cookie file '.$path);
		}
	}
	public static function open(string $path,mixed ...$options) : self {
		$jar = new self(...$options);
		if(is_file($path)){
			$jar->load(json_decode(strval(file_get_contents($path)),true,16,JSON_THROW_ON_ERROR));
		}
		return $jar;
	}
	public function getIterator() : \ArrayIterator {
		return new \ArrayIterator($this->all());
	}
	public function count() : int {
		return count($this->cookies);
	}
}

?>