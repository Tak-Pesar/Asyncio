<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

final class Uri implements \Stringable {
	public const array PORTS = array('http'=>80,'https'=>443,'ws'=>80,'wss'=>443);

	public function __construct(public readonly string $scheme = '',public readonly string $host = '',public readonly ? int $port = null,public readonly string $path = '/',public readonly string $query = '',public readonly string $fragment = '',#[\SensitiveParameter] public readonly string $user = '',#[\SensitiveParameter] public readonly string $password = ''){
	}
	public static function parse(self | string $uri) : self {
		if($uri instanceof self){
			return $uri;
		}
		$uri = trim($uri);
		if(preg_match('/[\x00-\x1f\x7f]/',$uri)){
			throw new \InvalidArgumentException('The URI contains control characters');
		}
		if(preg_match('~^(?:(?<scheme>[a-zA-Z][a-zA-Z0-9+.\-]*):)?(?://(?<authority>[^/?#]*))?(?<path>[^?#]*)(?:\?(?<query>[^#]*))?(?:#(?<fragment>.*))?$~',$uri,$match) !== 1){
			throw new \InvalidArgumentException('The URI is malformed');
		}
		$user = $password = $host = strval(null);
		$port = null;
		$authority = $match['authority'] ?? strval(null);
		if($authority !== strval(null)){
			$at = strrpos($authority,chr(64));
			if($at !== false){
				$parts = explode(chr(58),substr($authority,0,$at),2);
				$user = rawurldecode($parts[0]);
				$password = rawurldecode($parts[1] ?? strval(null));
				$authority = substr($authority,$at + 1);
			}
			if(preg_match('~^(?<host>\[[0-9a-fA-F:.]+\]|[^:\[\]]*)(?::(?<port>\d*))?$~',$authority,$parts) !== 1){
				throw new \InvalidArgumentException('The URI has a malformed authority');
			}
			$host = strtolower($parts['host']);
			if(preg_match('/[\s\/?#@\\\\<>"]/',$host)){
				throw new \InvalidArgumentException('The URI has an invalid host');
			}
			if(isset($parts['port']) and $parts['port'] !== strval(null)){
				$port = intval($parts['port']);
				if($port < 1 or $port > 65535){
					throw new \InvalidArgumentException('The URI has an invalid port');
				}
			}
			if(preg_match('/[^\x00-\x7f]/',$host) and function_exists('idn_to_ascii')){
				$host = idn_to_ascii($host,IDNA_DEFAULT,INTL_IDNA_VARIANT_UTS46) ?: $host;
			}
		}
		$scheme = strtolower($match['scheme'] ?? strval(null));
		$path = self::encode($match['path'],'/@:!$&\'()*+,;=');
		return new self($scheme,$host,$port === (self::PORTS[$scheme] ?? null) ? null : $port,($path === strval(null) and $host !== strval(null)) ? '/' : $path,self::encode($match['query'] ?? strval(null),'/@:!$&\'()*+,;=?'),self::encode($match['fragment'] ?? strval(null),'/@:!$&\'()*+,;=?'),$user,$password);
	}
	private static function encode(string $value,string $allowed) : string {
		return preg_replace_callback('/%(?![0-9a-fA-F]{2})|[^%a-zA-Z0-9\-._~'.preg_quote($allowed,'/').']/',static fn(array $match) : string => rawurlencode($match[0]),$value);
	}
	public function resolve(self | string $reference) : self {
		$reference = self::parse($reference);
		if($reference->scheme !== strval(null)){
			return $reference->with(path : self::normalize($reference->path));
		} else if($reference->host !== strval(null)){
			return $reference->with(scheme : $this->scheme,path : self::normalize($reference->path));
		} else if($reference->path === strval(null)){
			return $this->with(query : $reference->query === strval(null) ? $this->query : $reference->query,fragment : $reference->fragment);
		} else if(str_starts_with($reference->path,'/')){
			return $this->with(path : self::normalize($reference->path),query : $reference->query,fragment : $reference->fragment);
		} else {
			$base = substr($this->path,0,intval(strrpos($this->path,'/')) + 1);
			return $this->with(path : self::normalize(($base === strval(null) ? '/' : $base).$reference->path),query : $reference->query,fragment : $reference->fragment);
		}
	}
	private static function normalize(string $path) : string {
		$output = array();
		$segments = explode('/',$path);
		foreach($segments as $index => $segment){
			if($segment === '..'){
				count($output) > 1 and array_pop($output);
			} else if($segment !== chr(46)){
				$output []= $segment;
				continue;
			}
			if($index === count($segments) - 1){
				$output []= strval(null);
			}
		}
		$path = implode('/',$output);
		return $path === strval(null) ? '/' : $path;
	}
	public function with(? string $scheme = null,? string $host = null,int | null | false $port = false,? string $path = null,? string $query = null,? string $fragment = null,? string $user = null,? string $password = null) : self {
		$scheme ??= $this->scheme;
		$port = $port === false ? $this->port : $port;
		return new self($scheme,$host ?? $this->host,$port === (self::PORTS[$scheme] ?? null) ? null : $port,$path ?? $this->path,$query ?? $this->query,$fragment ?? $this->fragment,$user ?? $this->user,$password ?? $this->password);
	}
	public function withQuery(array $parameters,bool $merge = true) : self {
		$current = $merge ? self::parseQuery($this->query) : array();
		return $this->with(query : self::buildQuery(array_merge($current,$parameters)));
	}
	public static function buildQuery(array $parameters) : string {
		$pairs = array();
		$walk = static function(array $values,? string $prefix) use(& $walk,& $pairs) : void {
			foreach($values as $key => $value){
				$name = is_null($prefix) ? strval($key) : (is_int($key) ? $prefix.'[]' : $prefix.'['.$key.']');
				if(is_array($value)){
					$walk($value,$name);
				} else if(is_null($value) === false){
					$pairs []= rawurlencode($name).chr(61).rawurlencode(is_bool($value) ? strval(intval($value)) : strval($value));
				}
			}
		};
		$walk($parameters,null);
		return implode(chr(38),$pairs);
	}
	public static function parseQuery(string $query) : array {
		$result = array();
		foreach(explode(chr(38),$query) as $pair){
			if($pair === strval(null)){
				continue;
			}
			$parts = explode(chr(61),$pair,2);
			$name = urldecode($parts[0]);
			$value = urldecode($parts[1] ?? strval(null));
			if(preg_match('/^([^\[]+)((?:\[[^\]]*\])+)$/',$name,$match)){
				preg_match_all('/\[([^\]]*)\]/',$match[2],$keys);
				$target = & $result[$match[1]];
				foreach(array_slice($keys[1],0,8) as $key){
					if(is_array($target) === false){
						$target = array();
					}
					if($key === strval(null)){
						$target = & $target[];
					} else {
						$target = & $target[$key];
					}
				}
				$target = $value;
				unset($target);
			} else {
				$result[$name] = $value;
			}
		}
		return $result;
	}
	public function getQuery() : array {
		return self::parseQuery($this->query);
	}
	public function getPort() : int {
		return $this->port ?? self::PORTS[$this->scheme] ?? 0;
	}
	public function getAuthority() : string {
		return $this->host.(is_null($this->port) ? strval(null) : chr(58).$this->port);
	}
	public function getOrigin() : string {
		return $this->scheme.'://'.$this->getAuthority();
	}
	public function getTarget() : string {
		return ($this->path === strval(null) ? '/' : $this->path).($this->query === strval(null) ? strval(null) : chr(63).$this->query);
	}
	public function isSecure() : bool {
		return $this->scheme === 'https' or $this->scheme === 'wss';
	}
	public function isAbsolute() : bool {
		return $this->scheme !== strval(null) and $this->host !== strval(null);
	}
	public function __toString() : string {
		$uri = $this->scheme === strval(null) ? strval(null) : $this->scheme.chr(58);
		if($this->host !== strval(null)){
			$uri .= '//'.($this->user === strval(null) ? strval(null) : rawurlencode($this->user).($this->password === strval(null) ? strval(null) : chr(58).rawurlencode($this->password)).chr(64)).$this->getAuthority();
		}
		return $uri.$this->path.($this->query === strval(null) ? strval(null) : chr(63).$this->query).($this->fragment === strval(null) ? strval(null) : chr(35).$this->fragment);
	}
}

?>