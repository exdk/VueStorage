import Api from "./api.js";
import MD5 from "crypto-js/md5";

export default {
	entitiesParam: ['cId', 'gId', 'bId', 'fId', 'rId'],
	appData: {},
	setData (result, params) {
		let data = this.appData;
		if (!params) {
			for (let [resName, responce] of Object.entries(result)) {
				data[resName] = responce;
			}
			return;
		}
		this.entitiesParam.forEach((param, key, array) => {
			if (param in params) {
				let entityId = params[param];
				if (data[entityId] === undefined) {
					data[entityId] = {};
				}
				let nextParam = array[key + 1];	
				if (nextParam === undefined || 
					params[nextParam] === undefined)
				{
					for (let [resName, responce] of Object.entries(result)) {
					  data[entityId][resName] = responce;
					}
					return;
				}
				data = data[entityId];	
			}
		});
	},
	getData (field, to) {
		let data = this.appData;
		let success = true;
		if (to) {
			this.entitiesParam.forEach((param) => {
				if (param in to) {
					let entityId = to[param];
					if (data[entityId] === undefined) {
						success = false;
					} else {
						data = data[entityId];
					}
				}
			})
		}
		if (!success || data[field] === undefined) {
			return false;
		}
		return data[field];
	},
	deleteData (field, to) {
		let data = this.appData;
		let success = true;
		if (to) {
			this.entitiesParam.forEach((param) => {
				if (param in to) {
					let entityId = to[param];
					if (data[entityId] === undefined) {
						success = false;
					} else {
						data = data[entityId];
					}
				}
			})
		}
		if (!success || data[field] === undefined) {
			return false;
		}
		return delete(data[field]);
	},
	obtainData(self, obtainList, next) {
		let promises = [];
    	let prName = [];
    	let hashes = [];
		let obtainedData = {};
		obtainList.forEach(item => {
			let stored = item.stored;			
			let stoName = typeof stored == 'object' ? stored[0] : stored;
			let varName = typeof stored == 'object' ? stored[1] : stored;
			let itemData = null;
			if (stoName == 'info') {
				let lastParam = null;
	    		this.entitiesParam.forEach( param => {
	  				if (item.toParams[param]) {
	  					lastParam = param;
	  				}
	  			})
				let routeParams = structuredClone(item.toParams);
				delete routeParams[lastParam];
				let listData = this.getData('list', routeParams);
				if (listData.list) {
					let map = listData.list.map(data => data.id);
					let i = map.indexOf(Number(item.toParams[lastParam]));
					if (listData.list[i]) {
						itemData = listData.list[i];
						this.setData({[stoName]: itemData}, item.toParams);
					} else {
						console.log('Ошибка работы Storage')
						console.log(stoName + ' ' + varName)
						console.log(listData.list)
						console.log(itemData)
					}
				}
				
			}
			if (!itemData) {
				itemData = this.getData(stoName, item.toParams);
			}
			if (itemData) {
				if(self) {
					self[varName] = itemData;
				}
				obtainedData[varName] = itemData
			} else {
				let rez = this.runningRequests.handleParallel(stoName, item.toParams);
				if (typeof rez == 'string') {
					hashes.push(rez);
					promises.push(Api.getDataPromise(item.get, item.params));
				} else {
					promises.push(rez);
				}
  				prName.push(varName);
			}
		})
		let mapFunc = function(data) {
			if (typeof data.stored == 'object') {
				return data.stored[1]
			}
			return data.stored;
		}
		let ST = this;
		return new Promise(function(resolve) {
			if (promises.length) {
				Api.getDataResolve(promises, (result) => {
					prName.forEach((varName, key) => {
						if (result[key] && result[key].hasOwnProperty('data')) {
							result[key] = result[key].data;
						}
						let i = obtainList.map(mapFunc).indexOf(varName);
						let stored = obtainList[i].stored;
						let stoName = typeof stored == 'object' ? stored[0] : stored;
						ST.setData({[stoName]: result[key]}, obtainList[i].toParams);
						if(self) {
							self[varName] = result[key];
						}
						obtainedData[varName] = result[key];
					})
					hashes.forEach((hash) => {
						ST.runningRequests.resolveRequest(hash); 
					})
					if (next) {next()}
					resolve(obtainedData)
		  		})
			} else {
				if (next) {next()}
				resolve(obtainedData)
			}
		})
	},
	runningRequests: {
		requestsHashes: {},
		Storage() {return require('./storage.js').default},
		setRequest(hash) {
			this.requestsHashes[hash] = [];
		},
		resolveRequest(hash) {
			let callbacks = this.requestsHashes[hash];
			let hashList = Object.keys(this.requestsHashes);
			callbacks.forEach(callback => {
				callback(hashList);
			})
			delete this.requestsHashes[hash];
		},
		handleParallel(field, to) {
			let paramsValue = [];
			if (typeof to == 'object') {
				this.Storage().entitiesParam.forEach( param => {
	  				if (param in to) {
	  					paramsValue.push(Number(to[param]));
	  				}
	  			})
  			}
			let hash = MD5(JSON.stringify([field, paramsValue])).toString();
			if (this.requestsHashes[hash]) {
				return this.awaitDataPromise(hash, field, to);
			}
			this.setRequest(hash);
			return hash;
		},
		awaitDataPromise(hash, field, to) {
			let self = this;
        	return new Promise(function(resolve) {
        		let requestData = {};
        		let requestHash = structuredClone(hash);
        		requestData.field = structuredClone(field);
        		requestData.to = structuredClone(to);
        		self.requestsHashes[requestHash].push((target) => {
        			if (!target[requestHash]) {
						let Storage = self.Storage();
						let data = Storage.getData(requestData.field, requestData.to);
						if (typeof data == 'object') {
							data.success = true;
						}
        				resolve({data: data});
        			}
        		})
        	})
    	}
	}
}