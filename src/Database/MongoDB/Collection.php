<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database\MongoDB;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Database\MongoDB;

use Tak\Asyncio\Database\Cursor;

use Tak\Asyncio\Database\Errors\QueryError;

final class Collection {
	public function __construct(private readonly MongoDB $client,public readonly string $database,public readonly string $name){
	}
	public function insertOne(array | object $document,? Cancellation $cancellation = null) : mixed {
		return current($this->insertMany(array($document),true,$cancellation));
	}
	public function insertMany(array $documents,bool $ordered = true,? Cancellation $cancellation = null) : array {
		$ids = array();
		$batch = array();
		$size = 0;
		$count = $this->client->getLimit('maxWriteBatchSize',100000);
		$bytes = $this->client->getLimit('maxMessageSizeBytes',48000000) - (1 << 16);
		foreach($documents as $key => $document){
			$document = is_object($document) ? get_object_vars($document) : $document;
			if(array_key_exists('_id',$document) === false){
				$document = array('_id'=>new ObjectId) + $document;
			}
			$ids[$key] = $document['_id'];
			$encoded = Bson::encode($document);
			if($batch and (count($batch) >= $count or $size + strlen($encoded) > $bytes)){
				$this->client->command(array('insert'=>$this->name,'ordered'=>$ordered,'documents'=>$batch),$this->database,$cancellation);
				$batch = array();
				$size = 0;
			}
			$batch []= $encoded;
			$size += strlen($encoded);
		}
		if($batch){
			$this->client->command(array('insert'=>$this->name,'ordered'=>$ordered,'documents'=>$batch),$this->database,$cancellation);
		}
		return $ids;
	}
	public function find(array | object $filter = array(),array $options = array(),? Cancellation $cancellation = null) : Cursor {
		$reply = $this->client->command(array('find'=>$this->name,'filter'=>self::document($filter)) + $options,$this->database,$cancellation);
		return $this->client->cursor($reply['cursor'],$this->database,$options['batchSize'] ?? null);
	}
	public function findOne(array | object $filter = array(),array $options = array(),? Cancellation $cancellation = null) : ? array {
		$reply = $this->client->command(array('find'=>$this->name,'filter'=>self::document($filter),'limit'=>1,'singleBatch'=>true) + $options,$this->database,$cancellation);
		return $reply['cursor']['firstBatch'][0] ?? null;
	}
	public function updateOne(array | object $filter,array | object $update,array $options = array(),? Cancellation $cancellation = null) : array {
		return $this->update($filter,$update,false,$options,$cancellation);
	}
	public function updateMany(array | object $filter,array | object $update,array $options = array(),? Cancellation $cancellation = null) : array {
		return $this->update($filter,$update,true,$options,$cancellation);
	}
	public function replaceOne(array | object $filter,array | object $replacement,array $options = array(),? Cancellation $cancellation = null) : array {
		return $this->update($filter,self::document($replacement),false,$options,$cancellation);
	}
	public function deleteOne(array | object $filter,? Cancellation $cancellation = null) : int {
		return $this->client->command(array('delete'=>$this->name,'deletes'=>array(array('q'=>self::document($filter),'limit'=>1))),$this->database,$cancellation)['n'];
	}
	public function deleteMany(array | object $filter = array(),? Cancellation $cancellation = null) : int {
		return $this->client->command(array('delete'=>$this->name,'deletes'=>array(array('q'=>self::document($filter),'limit'=>0))),$this->database,$cancellation)['n'];
	}
	public function countDocuments(array | object $filter = array(),? Cancellation $cancellation = null) : int {
		$pipeline = array(array('$match'=>self::document($filter)),array('$group'=>array('_id'=>1,'n'=>array('$sum'=>1))));
		$row = $this->aggregate($pipeline,array(),$cancellation)->fetch();
		return is_null($row) ? 0 : intval($row['n']);
	}
	public function estimatedDocumentCount(? Cancellation $cancellation = null) : int {
		return intval($this->client->command(array('count'=>$this->name),$this->database,$cancellation)['n']);
	}
	public function distinct(string $key,array | object $filter = array(),? Cancellation $cancellation = null) : array {
		return $this->client->command(array('distinct'=>$this->name,'key'=>$key,'query'=>self::document($filter)),$this->database,$cancellation)['values'];
	}
	public function aggregate(array $pipeline,array $options = array(),? Cancellation $cancellation = null) : Cursor {
		$batchSize = $options['batchSize'] ?? null;
		unset($options['batchSize']);
		$command = array('aggregate'=>$this->name,'pipeline'=>array_values($pipeline),'cursor'=>is_null($batchSize) ? new \stdClass : array('batchSize'=>$batchSize)) + $options;
		$reply = $this->client->command($command,$this->database,$cancellation);
		return $this->client->cursor($reply['cursor'],$this->database,$batchSize);
	}
	public function findOneAndUpdate(array | object $filter,array | object $update,array $options = array(),? Cancellation $cancellation = null) : ? array {
		return $this->client->command(array('findAndModify'=>$this->name,'query'=>self::document($filter),'update'=>$update) + $options,$this->database,$cancellation)['value'] ?? null;
	}
	public function findOneAndDelete(array | object $filter,array $options = array(),? Cancellation $cancellation = null) : ? array {
		return $this->client->command(array('findAndModify'=>$this->name,'query'=>self::document($filter),'remove'=>true) + $options,$this->database,$cancellation)['value'] ?? null;
	}
	public function bulkWrite(array $operations,bool $ordered = true,? Cancellation $cancellation = null) : array {
		$summary = array('insertedCount'=>0,'matchedCount'=>0,'modifiedCount'=>0,'deletedCount'=>0,'upsertedCount'=>0,'insertedIds'=>array(),'upsertedIds'=>array());
		$groups = array();
		foreach(array_values($operations) as $index => $operation){
			$type = strval(array_key_first($operation));
			$arguments = array_values($operation[$type]);
			switch($type){
				case 'insertOne':
					$document = is_object($arguments[0]) ? get_object_vars($arguments[0]) : $arguments[0];
					$document = array_key_exists('_id',$document) ? $document : array('_id'=>new ObjectId) + $document;
					$summary['insertedIds'][$index] = $document['_id'];
					$entry = array('insert',$document);
					break;
				case 'updateOne':
				case 'updateMany':
				case 'replaceOne':
					$entry = array('update',array('q'=>self::document($arguments[0]),'u'=>$type === 'replaceOne' ? self::document($arguments[1]) : $arguments[1],'multi'=>$type === 'updateMany') + ($arguments[2] ?? array()));
					break;
				case 'deleteOne':
				case 'deleteMany':
					$entry = array('delete',array('q'=>self::document($arguments[0]),'limit'=>$type === 'deleteOne' ? 1 : 0));
					break;
				default:
					throw new \InvalidArgumentException('Unknown bulk operation '.$type.' !');
			}
			$last = array_key_last($groups);
			if($ordered and is_null($last) === false and $groups[$last][0] === $entry[0]){
				$groups[$last][1][$index] = $entry[1];
			} else if($ordered === false and array_key_exists($entry[0],$groups)){
				$groups[$entry[0]][1][$index] = $entry[1];
			} else if($ordered){
				$groups []= array($entry[0],array($index=>$entry[1]));
			} else {
				$groups[$entry[0]] = array($entry[0],array($index=>$entry[1]));
			}
		}
		foreach($groups as list($command,$items)){
			$indexes = array_keys($items);
			$reply = $this->client->command(array($command=>$this->name,'ordered'=>$ordered,MongoDB::SEQUENCES[$command]=>array_values($items)),$this->database,$cancellation);
			if($command === 'insert'){
				$summary['insertedCount'] += $reply['n'];
			} else if($command === 'delete'){
				$summary['deletedCount'] += $reply['n'];
			} else {
				$upserted = $reply['upserted'] ?? array();
				$summary['matchedCount'] += $reply['n'] - count($upserted);
				$summary['modifiedCount'] += $reply['nModified'] ?? 0;
				$summary['upsertedCount'] += count($upserted);
				foreach($upserted as $item){
					$summary['upsertedIds'][$indexes[$item['index']]] = $item['_id'];
				}
			}
		}
		return $summary;
	}
	public function createIndex(array $keys,array $options = array(),? Cancellation $cancellation = null) : string {
		$name = $options['name'] ?? implode(chr(95),array_map(static fn(string $key,mixed $direction) : string => $key.chr(95).$direction,array_keys($keys),$keys));
		$this->client->command(array('createIndexes'=>$this->name,'indexes'=>array(array('key'=>$keys,'name'=>$name) + $options)),$this->database,$cancellation);
		return $name;
	}
	public function dropIndex(string $name,? Cancellation $cancellation = null) : void {
		$this->client->command(array('dropIndexes'=>$this->name,'index'=>$name),$this->database,$cancellation);
	}
	public function listIndexes(? Cancellation $cancellation = null) : array {
		$reply = $this->client->command(array('listIndexes'=>$this->name),$this->database,$cancellation);
		return $this->client->cursor($reply['cursor'],$this->database,null)->all();
	}
	public function drop(? Cancellation $cancellation = null) : void {
		try {
			$this->client->command(array('drop'=>$this->name),$this->database,$cancellation);
		} catch(QueryError $error){
			if($error->getCode() !== 26){
				throw $error;
			}
		}
	}
	private function update(array | object $filter,array | object $update,bool $multi,array $options,? Cancellation $cancellation) : array {
		$statement = array('q'=>self::document($filter),'u'=>$update,'multi'=>$multi) + $options;
		$reply = $this->client->command(array('update'=>$this->name,'updates'=>array($statement)),$this->database,$cancellation);
		$upserted = $reply['upserted'][0]['_id'] ?? null;
		return array('matched'=>$reply['n'] - count($reply['upserted'] ?? array()),'modified'=>$reply['nModified'] ?? 0,'upsertedId'=>$upserted);
	}
	private static function document(array | object $value) : array | object {
		return (is_array($value) and empty($value)) ? new \stdClass : $value;
	}
}

?>